//! Framed binary TCP peer transport and single-identity composition root for
//! multi-process OpenRaft (`--features cluster-raft`).
//!
//! Spec 0013 wire format (`"HKRW"` v1, fixed 60-byte big-endian header):
//! - `[0..4]`   `magic` = `0x484B_5257` (`b"HKRW"`)
//! - `[4]`      `version` = `1`
//! - `[5]`      `msg_class` = `0` (Request) | `1` (Response)
//! - `[6]`      `kind` = `0` (`AppendEntries`) | `1` (`Vote`) | `2` (`InstallSnapshot`)
//! - `[7]`      `reserved` = `0`
//! - `[8..24]`  `cluster_id` (`[u8; 16]`)
//! - `[24..32]` `group_id` (`u64`; `0` = catalog, `1..=LOGICAL_SHARD_COUNT` = data)
//! - `[32..40]` `source_node_id` (`u64`)
//! - `[40..48]` `target_node_id` (`u64`)
//! - `[48..56]` `request_id` (`u64`, strictly `> 0`)
//! - `[56..60]` `payload_len` (`u32`, strictly `> 0` and `<= frame_cap(kind)`)
//! - `[60..]`   `bincode`-encoded request or `Result<Response, RaftError<...>>`
//!
//! Every header field is validated fail-closed **before** allocating a body
//! buffer or invoking any Raft RPC handler. Outbound peers share a persistent,
//! full-duplex multiplexed TCP connection pool with `TCP_NODELAY`, `64 KiB`
//! buffered reads, batched `64 KiB` writes, and [`SharedPeerTransport`]
//! global/per-peer/per-group/snapshot-byte admission.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bincode::Options;
use openraft::error::{
    InitializeError, InstallSnapshotError, NetworkError, RPCError, RaftError, RemoteError,
    Unreachable,
};
use openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    Raft, VoteRequest, VoteResponse,
};
use openraft::{Config, ServerState};
use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{mpsc, oneshot, watch, Mutex as AsyncMutex, Semaphore};
use tokio::task::JoinHandle;
use tokio::time::interval;

use crate::data_model::Clock;
use crate::data_plane::CodecLimitsV2;
use crate::data_plane_runtime::{
    serve_listener_v2_with_metrics, DataPlaneV2Metrics, RuntimeError, RuntimeLimits,
};
use crate::group_registry::GroupKind;
use crate::group_transport::{
    GroupRpcEnvelope, GroupRpcKind, SharedPeerTransport, SharedPeerTransportConfig,
    SharedPeerTransportError, TransportPermit,
};
use crate::movement::{
    LiveMembershipOperator, LocalReplicaJanitor, MovementDriver, MovementDriverConfig,
    MovementMetrics,
};
use crate::movement_admission::{MovementWorkAdmission, MovementWorkConfig};
use crate::placement::{CatalogState, EligibleNode, GroupId, PLACEMENT_CATALOG_GROUP_ID};
use crate::placement_node::FsReplicaJanitor;
use crate::placement_raft::{CatalogGroupError, PlacementCatalogGroup};
use crate::raft::{HomeKvRaftConfig, HomeKvStateMachine, RaftNode, RaftNodeId};
use crate::raft_data_plane::{
    DataPlaneV2Totals, PlacementNodeDataPlaneHandler, ReplicatedShardRequestHandler,
};
use crate::raft_network::RaftRpcHandler;
use crate::raft_observability::HomeKvReplicaObserver;
use crate::raft_storage::HomeKvRaftLogStore;
use crate::routing::RouteRedirectMetrics;
use crate::security::{
    validate_handshake_timeout, TlsClientAuthMode, TlsClientConnector, TlsServerAcceptor,
};
use crate::storage::LOGICAL_SHARD_COUNT;

/// Fixed 4-byte protocol magic `"HKRW"` encoded big-endian.
pub const RAFT_WIRE_MAGIC: u32 = 0x484B_5257;
/// Raw 4-byte protocol magic bytes.
pub const RAFT_WIRE_MAGIC_BYTES: [u8; 4] = *b"HKRW";
/// Wire protocol version.
pub const RAFT_WIRE_VERSION: u8 = 1;
/// Fixed header size in bytes.
pub const RAFT_WIRE_HEADER_LEN: usize = 60;
/// Default and ceiling payload size for `AppendEntries` and `Vote` frames (4 MiB).
pub const DEFAULT_MAX_RPC_FRAME_BYTES: usize = 4_194_304;
/// Default and ceiling payload size for `InstallSnapshot` frames (16 MiB).
pub const DEFAULT_MAX_SNAPSHOT_FRAME_BYTES: usize = 16_777_216;
/// Default `64 KiB` read/write buffer size for multiplexed TCP sockets.
pub const DEFAULT_IO_BUFFER_BYTES: usize = 64 * 1024;

type RpcResult<T, E = RaftError<RaftNodeId>> = Result<T, RPCError<RaftNodeId, RaftNode, E>>;

/// Frame class discriminator (header byte 5).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum FrameMsgClass {
    Request = 0,
    Response = 1,
}

impl FrameMsgClass {
    fn from_byte(byte: u8) -> Result<Self, WireError> {
        match byte {
            0 => Ok(Self::Request),
            1 => Ok(Self::Response),
            other => Err(WireError::InvalidMsgClass(other)),
        }
    }
}

fn rpc_kind_to_byte(kind: GroupRpcKind) -> u8 {
    match kind {
        GroupRpcKind::AppendEntries => 0,
        GroupRpcKind::Vote => 1,
        GroupRpcKind::InstallSnapshot => 2,
    }
}

fn rpc_kind_from_byte(byte: u8) -> Result<GroupRpcKind, WireError> {
    match byte {
        0 => Ok(GroupRpcKind::AppendEntries),
        1 => Ok(GroupRpcKind::Vote),
        2 => Ok(GroupRpcKind::InstallSnapshot),
        other => Err(WireError::InvalidRpcKind(other)),
    }
}

/// Convert a wire `GroupId` into [`GroupKind`] fail-closed.
pub fn group_kind_from_id(group_id: GroupId) -> Result<GroupKind, WireError> {
    if group_id == PLACEMENT_CATALOG_GROUP_ID {
        return Ok(GroupKind::PlacementCatalog);
    }
    let shard_id = group_id - 1;
    if shard_id >= u64::from(LOGICAL_SHARD_COUNT) {
        return Err(WireError::InvalidGroupId(group_id));
    }
    Ok(GroupKind::Data {
        shard_id: shard_id as u16,
    })
}

/// Errors produced by the `"HKRW"` wire codec, connection pool, or server.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WireError {
    InvalidConfig(String),
    InvalidMagic(u32),
    InvalidVersion(u8),
    NonZeroReserved(u8),
    InvalidMsgClass(u8),
    UnexpectedMsgClass {
        expected: FrameMsgClass,
        actual: FrameMsgClass,
    },
    InvalidRpcKind(u8),
    ClusterIdMismatch,
    InvalidGroupId(GroupId),
    UnknownSourceNode(RaftNodeId),
    SourceNodeMismatch {
        expected: RaftNodeId,
        actual: RaftNodeId,
    },
    TargetNodeMismatch {
        expected: RaftNodeId,
        actual: RaftNodeId,
    },
    InvalidRequestId,
    ResponseHeaderMismatch {
        request_id: u64,
    },
    EmptyPayload,
    FrameTooLarge {
        kind: GroupRpcKind,
        len: usize,
        cap: usize,
    },
    UnknownPeer(RaftNodeId),
    UnknownGroup(GroupId),
    PeerBusy(String),
    ConnectFailed(String),
    Timeout(String),
    ConnectionClosed,
    Io(String),
    Codec(String),
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "invalid raft wire config: {msg}"),
            Self::InvalidMagic(m) => write!(f, "invalid raft wire magic: 0x{m:08x}"),
            Self::InvalidVersion(v) => write!(f, "unsupported raft wire version: {v}"),
            Self::NonZeroReserved(r) => write!(f, "non-zero reserved header byte: {r}"),
            Self::InvalidMsgClass(c) => write!(f, "invalid raft wire msg_class: {c}"),
            Self::UnexpectedMsgClass { expected, actual } => {
                write!(f, "expected msg_class {expected:?}, got {actual:?}")
            }
            Self::InvalidRpcKind(k) => write!(f, "invalid raft wire rpc kind: {k}"),
            Self::ClusterIdMismatch => write!(f, "raft wire cluster_id mismatch"),
            Self::InvalidGroupId(g) => write!(f, "invalid raft wire group_id: {g}"),
            Self::UnknownSourceNode(id) => write!(f, "unknown raft wire source_node_id: {id}"),
            Self::SourceNodeMismatch { expected, actual } => write!(
                f,
                "raft wire source_node_id mismatch: expected {expected}, got {actual}"
            ),
            Self::TargetNodeMismatch { expected, actual } => write!(
                f,
                "raft wire target_node_id mismatch: expected {expected}, got {actual}"
            ),
            Self::InvalidRequestId => write!(f, "raft wire request_id must be non-zero"),
            Self::ResponseHeaderMismatch { request_id } => {
                write!(f, "raft wire response header mismatch for request_id={request_id}")
            }
            Self::EmptyPayload => write!(f, "raft wire payload_len must be non-zero"),
            Self::FrameTooLarge { kind, len, cap } => {
                write!(f, "raft wire {kind:?} frame {len} bytes exceeds cap {cap}")
            }
            Self::UnknownPeer(id) => write!(f, "raft peer {id} is not configured"),
            Self::UnknownGroup(g) => write!(f, "raft group {g} is not registered locally"),
            Self::PeerBusy(msg) => write!(f, "raft peer admission saturated: {msg}"),
            Self::ConnectFailed(msg) => write!(f, "raft peer connect failed: {msg}"),
            Self::Timeout(msg) => write!(f, "raft wire timeout: {msg}"),
            Self::ConnectionClosed => write!(f, "raft peer connection closed"),
            Self::Io(msg) => write!(f, "raft wire I/O error: {msg}"),
            Self::Codec(msg) => write!(f, "raft wire codec error: {msg}"),
        }
    }
}

impl Error for WireError {}

/// Optional mutual-TLS configuration for `"HKRW"` Raft peer RPC sockets (Spec 0014).
#[derive(Clone, Debug)]
pub struct RaftWireTlsConfig {
    /// Inbound peer mTLS acceptor (MUST enforce `TlsClientAuthMode::Require`).
    pub acceptor: Arc<TlsServerAcceptor>,
    /// Outbound peer mTLS connector presenting this node's cert/key and trusting the cluster CA.
    pub connector: Arc<TlsClientConnector>,
    /// Bounded TLS handshake timeout enforced on both inbound accepts and outbound dials.
    pub handshake_timeout: Duration,
    /// Optional per-peer TLS `ServerName` overrides (defaults to peer IP/host from `SocketAddr`).
    pub peer_server_names: BTreeMap<RaftNodeId, String>,
}

impl RaftWireTlsConfig {
    pub fn new(
        acceptor: Arc<TlsServerAcceptor>,
        connector: Arc<TlsClientConnector>,
        handshake_timeout: Duration,
        peer_server_names: BTreeMap<RaftNodeId, String>,
    ) -> Result<Self, WireError> {
        let cfg = Self {
            acceptor,
            connector,
            handshake_timeout,
            peer_server_names,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), WireError> {
        validate_handshake_timeout(self.handshake_timeout)
            .map_err(|e| WireError::InvalidConfig(e.to_string()))?;
        if self.acceptor.client_auth() != TlsClientAuthMode::Require {
            return Err(WireError::InvalidConfig(
                "raft_wire TLS acceptor must enforce tls_client_auth=require".into(),
            ));
        }
        Ok(())
    }
}

/// Bounds and timeout settings for the `"HKRW"` TCP transport.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RaftWireConfig {
    /// Maximum payload bytes for `AppendEntries` and `Vote` (default/ceiling 4 MiB).
    pub max_rpc_frame_bytes: usize,
    /// Maximum payload bytes for `InstallSnapshot` (default/ceiling 16 MiB).
    pub max_snapshot_frame_bytes: usize,
    /// TCP dial timeout.
    pub connect_timeout: Duration,
    /// Per-frame socket read/write timeout (applied once header bytes start or when writing).
    pub io_timeout: Duration,
    /// End-to-end outbound RPC deadline.
    pub rpc_timeout: Duration,
    /// Maximum concurrent accepted peer TCP connections.
    pub max_inbound_connections: usize,
    /// Maximum concurrent dispatched RPC handlers per accepted TCP connection.
    pub max_concurrent_requests_per_conn: usize,
    /// Bounded outbound frame queue depth per multiplexed socket.
    pub writer_channel_capacity: usize,
    /// Buffered reader capacity per socket (default 64 KiB).
    pub read_buf_bytes: usize,
    /// Batched writer flush buffer capacity per socket (default 64 KiB).
    pub write_buf_bytes: usize,
}

impl Default for RaftWireConfig {
    fn default() -> Self {
        Self {
            max_rpc_frame_bytes: DEFAULT_MAX_RPC_FRAME_BYTES,
            max_snapshot_frame_bytes: DEFAULT_MAX_SNAPSHOT_FRAME_BYTES,
            connect_timeout: Duration::from_secs(2),
            io_timeout: Duration::from_secs(5),
            rpc_timeout: Duration::from_secs(5),
            max_inbound_connections: 128,
            max_concurrent_requests_per_conn: 256,
            writer_channel_capacity: 1024,
            read_buf_bytes: DEFAULT_IO_BUFFER_BYTES,
            write_buf_bytes: DEFAULT_IO_BUFFER_BYTES,
        }
    }
}

impl RaftWireConfig {
    pub fn validate(self) -> Result<Self, WireError> {
        if self.max_rpc_frame_bytes == 0 || self.max_rpc_frame_bytes > DEFAULT_MAX_RPC_FRAME_BYTES {
            return Err(WireError::InvalidConfig(format!(
                "max_rpc_frame_bytes must be in 1..={DEFAULT_MAX_RPC_FRAME_BYTES}"
            )));
        }
        if self.max_snapshot_frame_bytes < self.max_rpc_frame_bytes
            || self.max_snapshot_frame_bytes > DEFAULT_MAX_SNAPSHOT_FRAME_BYTES
        {
            return Err(WireError::InvalidConfig(format!(
                "max_snapshot_frame_bytes must be in {}..={DEFAULT_MAX_SNAPSHOT_FRAME_BYTES}",
                self.max_rpc_frame_bytes
            )));
        }
        if self.connect_timeout.is_zero()
            || self.io_timeout.is_zero()
            || self.rpc_timeout.is_zero()
        {
            return Err(WireError::InvalidConfig("timeouts must be positive".into()));
        }
        if self.max_inbound_connections == 0
            || self.max_concurrent_requests_per_conn == 0
            || self.writer_channel_capacity == 0
            || self.read_buf_bytes == 0
            || self.write_buf_bytes == 0
        {
            return Err(WireError::InvalidConfig(
                "connection, concurrency, queue, and buffer limits must be positive".into(),
            ));
        }
        Ok(self)
    }

    pub fn frame_cap(&self, kind: GroupRpcKind) -> usize {
        match kind {
            GroupRpcKind::AppendEntries | GroupRpcKind::Vote => self.max_rpc_frame_bytes,
            GroupRpcKind::InstallSnapshot => self.max_snapshot_frame_bytes,
        }
    }
}

/// Default [`SharedPeerTransportConfig`] sized for multi-shard TCP multiplexing.
pub fn default_shared_peer_transport_config() -> SharedPeerTransportConfig {
    SharedPeerTransportConfig {
        connection_pool_width: 2,
        global_inflight_rpcs: 1024,
        global_inflight_bytes: 128 * 1024 * 1024,
        per_peer_inflight_rpcs: 512,
        per_peer_inflight_bytes: 64 * 1024 * 1024,
        per_group_inflight_rpcs: 64,
        per_group_inflight_bytes: 32 * 1024 * 1024,
        global_snapshot_inflight_bytes: 64 * 1024 * 1024,
        per_peer_snapshot_inflight_bytes: 32 * 1024 * 1024,
    }
}

/// Fixed 60-byte `"HKRW"` v1 wire frame header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FrameHeader {
    pub msg_class: FrameMsgClass,
    pub kind: GroupRpcKind,
    pub cluster_id: [u8; 16],
    pub group_id: GroupId,
    pub source_node_id: RaftNodeId,
    pub target_node_id: RaftNodeId,
    pub request_id: u64,
    pub payload_len: u32,
}

impl FrameHeader {
    pub fn encode(&self) -> [u8; RAFT_WIRE_HEADER_LEN] {
        let mut out = [0u8; RAFT_WIRE_HEADER_LEN];
        out[0..4].copy_from_slice(&RAFT_WIRE_MAGIC.to_be_bytes());
        out[4] = RAFT_WIRE_VERSION;
        out[5] = self.msg_class as u8;
        out[6] = rpc_kind_to_byte(self.kind);
        out[7] = 0;
        out[8..24].copy_from_slice(&self.cluster_id);
        out[24..32].copy_from_slice(&self.group_id.to_be_bytes());
        out[32..40].copy_from_slice(&self.source_node_id.to_be_bytes());
        out[40..48].copy_from_slice(&self.target_node_id.to_be_bytes());
        out[48..56].copy_from_slice(&self.request_id.to_be_bytes());
        out[56..60].copy_from_slice(&self.payload_len.to_be_bytes());
        out
    }

    pub fn decode(raw: &[u8; RAFT_WIRE_HEADER_LEN]) -> Result<Self, WireError> {
        let magic = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
        if magic != RAFT_WIRE_MAGIC {
            return Err(WireError::InvalidMagic(magic));
        }
        let version = raw[4];
        if version != RAFT_WIRE_VERSION {
            return Err(WireError::InvalidVersion(version));
        }
        let msg_class = FrameMsgClass::from_byte(raw[5])?;
        let kind = rpc_kind_from_byte(raw[6])?;
        let reserved = raw[7];
        if reserved != 0 {
            return Err(WireError::NonZeroReserved(reserved));
        }
        let mut cluster_id = [0u8; 16];
        cluster_id.copy_from_slice(&raw[8..24]);
        let group_id = u64::from_be_bytes(raw[24..32].try_into().expect("8 bytes"));
        let source_node_id = u64::from_be_bytes(raw[32..40].try_into().expect("8 bytes"));
        let target_node_id = u64::from_be_bytes(raw[40..48].try_into().expect("8 bytes"));
        let request_id = u64::from_be_bytes(raw[48..56].try_into().expect("8 bytes"));
        let payload_len = u32::from_be_bytes(raw[56..60].try_into().expect("4 bytes"));

        Ok(Self {
            msg_class,
            kind,
            cluster_id,
            group_id,
            source_node_id,
            target_node_id,
            request_id,
            payload_len,
        })
    }

    /// Pre-allocation validation for inbound server request headers.
    pub fn validate_request(
        &self,
        expected_cluster_id: &[u8; 16],
        known_peers: &BTreeSet<RaftNodeId>,
        local_node_id: RaftNodeId,
        config: &RaftWireConfig,
    ) -> Result<usize, WireError> {
        if self.msg_class != FrameMsgClass::Request {
            return Err(WireError::UnexpectedMsgClass {
                expected: FrameMsgClass::Request,
                actual: self.msg_class,
            });
        }
        if &self.cluster_id != expected_cluster_id {
            return Err(WireError::ClusterIdMismatch);
        }
        let _ = group_kind_from_id(self.group_id)?;
        if !known_peers.contains(&self.source_node_id) {
            return Err(WireError::UnknownSourceNode(self.source_node_id));
        }
        if self.target_node_id != local_node_id {
            return Err(WireError::TargetNodeMismatch {
                expected: local_node_id,
                actual: self.target_node_id,
            });
        }
        self.validate_common_bounds(config)
    }

    /// Pre-allocation validation for inbound client response headers.
    pub fn validate_response(
        &self,
        expected_cluster_id: &[u8; 16],
        expected_peer_id: RaftNodeId,
        local_node_id: RaftNodeId,
        config: &RaftWireConfig,
    ) -> Result<usize, WireError> {
        if self.msg_class != FrameMsgClass::Response {
            return Err(WireError::UnexpectedMsgClass {
                expected: FrameMsgClass::Response,
                actual: self.msg_class,
            });
        }
        if &self.cluster_id != expected_cluster_id {
            return Err(WireError::ClusterIdMismatch);
        }
        let _ = group_kind_from_id(self.group_id)?;
        if self.source_node_id != expected_peer_id {
            return Err(WireError::SourceNodeMismatch {
                expected: expected_peer_id,
                actual: self.source_node_id,
            });
        }
        if self.target_node_id != local_node_id {
            return Err(WireError::TargetNodeMismatch {
                expected: local_node_id,
                actual: self.target_node_id,
            });
        }
        self.validate_common_bounds(config)
    }

    fn validate_common_bounds(&self, config: &RaftWireConfig) -> Result<usize, WireError> {
        if self.request_id == 0 {
            return Err(WireError::InvalidRequestId);
        }
        let len = self.payload_len as usize;
        if len == 0 {
            return Err(WireError::EmptyPayload);
        }
        let cap = config.frame_cap(self.kind);
        if len > cap {
            return Err(WireError::FrameTooLarge {
                kind: self.kind,
                len,
                cap,
            });
        }
        Ok(len)
    }
}

fn bincode_options_with_limit(limit: usize) -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
        .with_limit(limit as u64)
        .reject_trailing_bytes()
}

fn encode_payload<T: Serialize>(value: &T, kind: GroupRpcKind, config: &RaftWireConfig) -> Result<Vec<u8>, WireError> {
    let cap = config.frame_cap(kind);
    let size = bincode::serialized_size(value)
        .map_err(|e| WireError::Codec(e.to_string()))? as usize;
    if size == 0 {
        return Err(WireError::EmptyPayload);
    }
    if size > cap {
        return Err(WireError::FrameTooLarge { kind, len: size, cap });
    }
    let mut payload = Vec::with_capacity(size);
    bincode::serialize_into(&mut payload, value).map_err(|e| WireError::Codec(e.to_string()))?;
    Ok(payload)
}

fn encode_frame(header: &FrameHeader, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(RAFT_WIRE_HEADER_LEN + payload.len());
    frame.extend_from_slice(&header.encode());
    frame.extend_from_slice(payload);
    frame
}

fn decode_payload<T: DeserializeOwned>(
    bytes: &[u8],
    kind: GroupRpcKind,
    config: &RaftWireConfig,
) -> Result<T, WireError> {
    let cap = config.frame_cap(kind);
    if bytes.is_empty() {
        return Err(WireError::EmptyPayload);
    }
    if bytes.len() > cap {
        return Err(WireError::FrameTooLarge {
            kind,
            len: bytes.len(),
            cap,
        });
    }
    bincode_options_with_limit(cap)
        .deserialize(bytes)
        .map_err(|e| WireError::Codec(e.to_string()))
}

struct OutboundFrame {
    bytes: Vec<u8>,
}

async fn write_and_flush<W: AsyncWrite + Unpin>(writer: &mut W, bytes: &[u8]) -> io::Result<()> {
    writer.write_all(bytes).await?;
    writer.flush().await
}

/// Drains queued frames into a reusable `buf_bytes` buffer (default 64 KiB) so
/// concurrent shard groups coalesce into a single `write_all` + `flush` batch
/// (ensuring `RustlsAsyncStream` pushes TLS records promptly).
async fn run_batched_writer<W: AsyncWrite + Unpin>(
    mut writer: W,
    mut rx: mpsc::Receiver<OutboundFrame>,
    buf_bytes: usize,
    io_timeout: Duration,
    on_close: impl FnOnce(),
) {
    let mut batch = Vec::with_capacity(buf_bytes);
    let mut deferred: Option<OutboundFrame> = None;

    loop {
        let first = match deferred.take() {
            Some(frame) => frame,
            None => match rx.recv().await {
                Some(frame) => frame,
                None => break,
            },
        };

        if first.bytes.len() >= buf_bytes {
            if tokio::time::timeout(io_timeout, write_and_flush(&mut writer, &first.bytes))
                .await
                .map_or(true, |res| res.is_err())
            {
                break;
            }
            continue;
        }

        batch.clear();
        batch.extend_from_slice(&first.bytes);

        while batch.len() < buf_bytes {
            match rx.try_recv() {
                Ok(next) => {
                    if batch.len() + next.bytes.len() <= buf_bytes {
                        batch.extend_from_slice(&next.bytes);
                    } else {
                        deferred = Some(next);
                        break;
                    }
                }
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
            }
        }

        if tokio::time::timeout(io_timeout, write_and_flush(&mut writer, &batch))
            .await
            .map_or(true, |res| res.is_err())
        {
            break;
        }
    }

    on_close();
}

/// Reads the 60-byte header: waits cleanly while the persistent connection is
/// idle between frames, then bounds the remaining 59 bytes with `io_timeout` so
/// a stalled partial header cannot pin the reader task.
async fn read_frame_header<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    io_timeout: Duration,
) -> Result<Option<[u8; RAFT_WIRE_HEADER_LEN]>, WireError> {
    let mut raw = [0u8; RAFT_WIRE_HEADER_LEN];
    let n = reader
        .read(&mut raw[..1])
        .await
        .map_err(|e| WireError::Io(e.to_string()))?;
    if n == 0 {
        return Ok(None);
    }
    tokio::time::timeout(io_timeout, reader.read_exact(&mut raw[1..]))
        .await
        .map_err(|_| WireError::Timeout("timed out reading frame header".into()))?
        .map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                WireError::ConnectionClosed
            } else {
                WireError::Io(e.to_string())
            }
        })?;
    Ok(Some(raw))
}

async fn read_frame_body<R: AsyncRead + Unpin>(
    reader: &mut BufReader<R>,
    len: usize,
    io_timeout: Duration,
) -> Result<Vec<u8>, WireError> {
    let mut body = vec![0u8; len];
    tokio::time::timeout(io_timeout, reader.read_exact(&mut body))
        .await
        .map_err(|_| WireError::Timeout("timed out reading frame body".into()))?
        .map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                WireError::ConnectionClosed
            } else {
                WireError::Io(e.to_string())
            }
        })?;
    Ok(body)
}

fn lock_std<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn next_request_id(counter: &AtomicU64) -> u64 {
    loop {
        let id = counter.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

struct PendingRpc {
    group_id: GroupId,
    kind: GroupRpcKind,
    reply: oneshot::Sender<Result<Vec<u8>, WireError>>,
}

struct MultiplexedPeerConnection {
    tx: mpsc::Sender<OutboundFrame>,
    pending: Arc<Mutex<BTreeMap<u64, PendingRpc>>>,
    closed: Arc<AtomicBool>,
    reader_task: Mutex<Option<JoinHandle<()>>>,
    writer_task: Mutex<Option<JoinHandle<()>>>,
}

impl MultiplexedPeerConnection {
    async fn connect(
        local_node_id: RaftNodeId,
        peer_id: RaftNodeId,
        addr: SocketAddr,
        cluster_id: [u8; 16],
        config: RaftWireConfig,
        tls: Option<RaftWireTlsConfig>,
    ) -> Result<Arc<Self>, WireError> {
        let stream = tokio::time::timeout(config.connect_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| WireError::Timeout(format!("connect to peer {peer_id} ({addr})")))?
            .map_err(|e| WireError::ConnectFailed(format!("peer {peer_id} ({addr}): {e}")))?;
        stream
            .set_nodelay(true)
            .map_err(|e| WireError::Io(format!("set_nodelay failed for peer {peer_id}: {e}")))?;

        if let Some(tls) = tls {
            let server_name = tls
                .peer_server_names
                .get(&peer_id)
                .map(String::as_str)
                .or_else(|| tls.connector.default_server_name())
                .map(str::to_owned)
                .unwrap_or_else(|| addr.ip().to_string());
            let timeout_ms = tls.handshake_timeout.as_millis() as u64;
            let tls_stream = tokio::time::timeout(
                tls.handshake_timeout,
                tls.connector.connect_tcp(stream, &server_name),
            )
            .await
            .map_err(|_| {
                WireError::Timeout(format!(
                    "TLS handshake to peer {peer_id} ({addr}) timed out after {timeout_ms}ms"
                ))
            })?
            .map_err(|e| {
                WireError::ConnectFailed(format!("TLS handshake to peer {peer_id} failed: {e}"))
            })?;
            Ok(Self::spawn_io(
                tls_stream,
                local_node_id,
                peer_id,
                cluster_id,
                config,
            ))
        } else {
            Ok(Self::spawn_io(
                stream,
                local_node_id,
                peer_id,
                cluster_id,
                config,
            ))
        }
    }

    fn spawn_io<S>(
        stream: S,
        local_node_id: RaftNodeId,
        peer_id: RaftNodeId,
        cluster_id: [u8; 16],
        config: RaftWireConfig,
    ) -> Arc<Self>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (read_half, write_half) = tokio::io::split(stream);
        let (tx, rx) = mpsc::channel::<OutboundFrame>(config.writer_channel_capacity);
        let pending: Arc<Mutex<BTreeMap<u64, PendingRpc>>> =
            Arc::new(Mutex::new(BTreeMap::new()));
        let closed = Arc::new(AtomicBool::new(false));

        let conn = Arc::new(Self {
            tx,
            pending: Arc::clone(&pending),
            closed: Arc::clone(&closed),
            reader_task: Mutex::new(None),
            writer_task: Mutex::new(None),
        });

        let writer_pending = Arc::clone(&pending);
        let writer_closed = Arc::clone(&closed);
        let writer_conn = Arc::downgrade(&conn);
        let writer_handle = tokio::spawn(run_batched_writer(
            write_half,
            rx,
            config.write_buf_bytes,
            config.io_timeout,
            move || {
                writer_closed.store(true, Ordering::Release);
                fail_all_pending(&writer_pending, WireError::ConnectionClosed);
                if let Some(c) = writer_conn.upgrade() {
                    if let Some(h) = lock_std(&c.reader_task).take() {
                        h.abort();
                    }
                }
            },
        ));

        let reader_pending = Arc::clone(&pending);
        let reader_closed = Arc::clone(&closed);
        let reader_conn = Arc::downgrade(&conn);
        let reader_handle = tokio::spawn(async move {
            let mut reader = BufReader::with_capacity(config.read_buf_bytes, read_half);
            let close_err = loop {
                let raw_header = match read_frame_header(&mut reader, config.io_timeout).await {
                    Ok(Some(raw)) => raw,
                    Ok(None) => break WireError::ConnectionClosed,
                    Err(err) => break err,
                };
                let header = match FrameHeader::decode(&raw_header) {
                    Ok(h) => h,
                    Err(err) => break err,
                };
                let payload_len = match header.validate_response(
                    &cluster_id,
                    peer_id,
                    local_node_id,
                    &config,
                ) {
                    Ok(len) => len,
                    Err(err) => break err,
                };
                let body = match read_frame_body(&mut reader, payload_len, config.io_timeout).await {
                    Ok(body) => body,
                    Err(err) => break err,
                };
                let entry = lock_std(&reader_pending).remove(&header.request_id);
                if let Some(pending_rpc) = entry {
                    if pending_rpc.group_id != header.group_id || pending_rpc.kind != header.kind {
                        let _ = pending_rpc.reply.send(Err(WireError::ResponseHeaderMismatch {
                            request_id: header.request_id,
                        }));
                        break WireError::ResponseHeaderMismatch {
                            request_id: header.request_id,
                        };
                    }
                    let _ = pending_rpc.reply.send(Ok(body));
                }
                // Unknown request_id means the caller cancelled or timed out;
                // the body has been fully consumed so framing remains intact.
            };
            reader_closed.store(true, Ordering::Release);
            fail_all_pending(&reader_pending, close_err);
            if let Some(c) = reader_conn.upgrade() {
                if let Some(h) = lock_std(&c.writer_task).take() {
                    h.abort();
                }
            }
        });

        *lock_std(&conn.reader_task) = Some(reader_handle);
        *lock_std(&conn.writer_task) = Some(writer_handle);
        conn
    }

    fn is_open(&self) -> bool {
        !self.closed.load(Ordering::Acquire) && !self.tx.is_closed()
    }
}

impl Drop for MultiplexedPeerConnection {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        fail_all_pending(&self.pending, WireError::ConnectionClosed);
        if let Some(h) = lock_std(&self.reader_task).take() {
            h.abort();
        }
        if let Some(h) = lock_std(&self.writer_task).take() {
            h.abort();
        }
    }
}

fn fail_all_pending(pending: &Mutex<BTreeMap<u64, PendingRpc>>, err: WireError) {
    let drained = std::mem::take(&mut *lock_std(pending));
    for (_, rpc) in drained {
        let _ = rpc.reply.send(Err(err.clone()));
    }
}

struct InflightGuard {
    pending: Arc<Mutex<BTreeMap<u64, PendingRpc>>>,
    request_id: u64,
    permit: Option<TransportPermit>,
    completed: bool,
}

impl InflightGuard {
    fn new(
        pending: Arc<Mutex<BTreeMap<u64, PendingRpc>>>,
        request_id: u64,
        permit: TransportPermit,
    ) -> Self {
        Self {
            pending,
            request_id,
            permit: Some(permit),
            completed: false,
        }
    }

    fn succeed(mut self) {
        self.completed = true;
        if let Some(permit) = self.permit.take() {
            permit.succeed();
        }
    }

    fn fail(mut self) {
        self.completed = true;
        lock_std(&self.pending).remove(&self.request_id);
        if let Some(permit) = self.permit.take() {
            permit.fail();
        }
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if !self.completed {
            lock_std(&self.pending).remove(&self.request_id);
            // Dropping `self.permit` records cancellation and releases all
            // global/peer/group/snapshot-byte counters without leaking.
            self.permit.take();
        }
    }
}

/// Shared pool of persistent multiplexed TCP connections indexed by
/// `(peer_id, connection_slot)`.
pub struct PeerConnectionPool {
    local_node_id: RaftNodeId,
    cluster_id: [u8; 16],
    peer_addrs: BTreeMap<RaftNodeId, SocketAddr>,
    wire_config: RaftWireConfig,
    tls: Option<RaftWireTlsConfig>,
    slots: BTreeMap<(RaftNodeId, usize), AsyncMutex<Option<Arc<MultiplexedPeerConnection>>>>,
    next_request_id: AtomicU64,
}

impl PeerConnectionPool {
    pub fn new(
        local_node_id: RaftNodeId,
        cluster_id: [u8; 16],
        peer_addrs: BTreeMap<RaftNodeId, SocketAddr>,
        pool_width: usize,
        wire_config: RaftWireConfig,
    ) -> Result<Self, WireError> {
        Self::new_with_tls(local_node_id, cluster_id, peer_addrs, pool_width, wire_config, None)
    }

    pub fn new_with_tls(
        local_node_id: RaftNodeId,
        cluster_id: [u8; 16],
        peer_addrs: BTreeMap<RaftNodeId, SocketAddr>,
        pool_width: usize,
        wire_config: RaftWireConfig,
        tls: Option<RaftWireTlsConfig>,
    ) -> Result<Self, WireError> {
        let wire_config = wire_config.validate()?;
        if let Some(tls_cfg) = &tls {
            tls_cfg.validate()?;
        }
        if pool_width == 0 {
            return Err(WireError::InvalidConfig(
                "connection_pool_width must be non-zero".into(),
            ));
        }
        let mut slots = BTreeMap::new();
        for &peer_id in peer_addrs.keys() {
            for slot in 0..pool_width {
                slots.insert((peer_id, slot), AsyncMutex::new(None));
            }
        }
        Ok(Self {
            local_node_id,
            cluster_id,
            peer_addrs,
            wire_config,
            tls,
            slots,
            next_request_id: AtomicU64::new(1),
        })
    }

    pub fn active_connection_count(&self) -> usize {
        self.slots
            .values()
            .filter(|slot| {
                slot.try_lock()
                    .ok()
                    .and_then(|g| g.as_ref().map(|c| c.is_open()))
                    .unwrap_or(true)
            })
            .count()
    }

    fn alloc_request_id(&self) -> u64 {
        next_request_id(&self.next_request_id)
    }

    async fn get_or_connect(
        &self,
        peer_id: RaftNodeId,
        slot: usize,
    ) -> Result<Arc<MultiplexedPeerConnection>, WireError> {
        let addr = *self
            .peer_addrs
            .get(&peer_id)
            .ok_or(WireError::UnknownPeer(peer_id))?;
        let slot_lock = self
            .slots
            .get(&(peer_id, slot))
            .ok_or(WireError::UnknownPeer(peer_id))?;
        let mut guard = slot_lock.lock().await;
        if let Some(existing) = guard.as_ref() {
            if existing.is_open() {
                return Ok(Arc::clone(existing));
            }
        }
        let conn = MultiplexedPeerConnection::connect(
            self.local_node_id,
            peer_id,
            addr,
            self.cluster_id,
            self.wire_config,
            self.tls.clone(),
        )
        .await?;
        *guard = Some(Arc::clone(&conn));
        Ok(conn)
    }

    async fn send_rpc(
        &self,
        transport: &SharedPeerTransport,
        group: GroupKind,
        kind: GroupRpcKind,
        target_node_id: RaftNodeId,
        payload: Vec<u8>,
    ) -> Result<Vec<u8>, WireError> {
        let group_id = group
            .group_id()
            .map_err(|e| WireError::InvalidConfig(e.to_string()))?;
        let request_id = self.alloc_request_id();
        let envelope = GroupRpcEnvelope::new(group, kind, request_id, payload.len())
            .map_err(|e| WireError::PeerBusy(e.to_string()))?;
        let permit = transport.try_admit(target_node_id, envelope).map_err(|e| match e {
            SharedPeerTransportError::UnknownPeer { peer_id } => WireError::UnknownPeer(peer_id),
            SharedPeerTransportError::Saturated { .. } => WireError::PeerBusy(e.to_string()),
            other => WireError::InvalidConfig(other.to_string()),
        })?;

        let slot = permit.connection_slot();
        let conn = match tokio::time::timeout(
            self.wire_config.rpc_timeout,
            self.get_or_connect(target_node_id, slot),
        )
        .await
        {
            Ok(Ok(conn)) => conn,
            Ok(Err(err)) => {
                permit.fail();
                return Err(err);
            }
            Err(_) => {
                permit.fail();
                return Err(WireError::Timeout(format!(
                    "rpc connect deadline exceeded for peer {target_node_id}"
                )));
            }
        };

        let header = FrameHeader {
            msg_class: FrameMsgClass::Request,
            kind,
            cluster_id: self.cluster_id,
            group_id,
            source_node_id: self.local_node_id,
            target_node_id,
            request_id,
            payload_len: payload.len() as u32,
        };
        let frame = encode_frame(&header, &payload);
        let (reply_tx, reply_rx) = oneshot::channel();
        lock_std(&conn.pending).insert(
            request_id,
            PendingRpc {
                group_id,
                kind,
                reply: reply_tx,
            },
        );
        let guard = InflightGuard::new(Arc::clone(&conn.pending), request_id, permit);

        if conn.tx.try_send(OutboundFrame { bytes: frame }).is_err() {
            guard.fail();
            return Err(WireError::PeerBusy(format!(
                "outbound writer queue saturated or closed for peer {target_node_id}"
            )));
        }

        match tokio::time::timeout(self.wire_config.rpc_timeout, reply_rx).await {
            Ok(Ok(Ok(body))) => {
                guard.succeed();
                Ok(body)
            }
            Ok(Ok(Err(err))) => {
                guard.fail();
                Err(err)
            }
            Ok(Err(_)) => {
                guard.fail();
                Err(WireError::ConnectionClosed)
            }
            Err(_) => {
                guard.fail();
                Err(WireError::Timeout(format!(
                    "rpc deadline exceeded for peer {target_node_id} group {group_id} request_id={request_id}"
                )))
            }
        }
    }
}

fn wire_err_to_rpc_err<E: Error + 'static>(err: WireError) -> RPCError<RaftNodeId, RaftNode, E> {
    match err {
        WireError::UnknownPeer(_) | WireError::ConnectFailed(_) => {
            let io_err = io::Error::new(io::ErrorKind::ConnectionRefused, err.to_string());
            RPCError::Unreachable(Unreachable::new(&io_err))
        }
        // Local admission backpressure (`PeerBusy`), writer queue saturation,
        // timeouts, and transient mid-stream errors map to retryable Network,
        // never false Unreachable.
        other => {
            let kind = match other {
                WireError::PeerBusy(_) => io::ErrorKind::WouldBlock,
                WireError::Timeout(_) => io::ErrorKind::TimedOut,
                _ => io::ErrorKind::Other,
            };
            let io_err = io::Error::new(kind, other.to_string());
            RPCError::Network(NetworkError::new(&io_err))
        }
    }
}

/// OpenRaft `RaftNetworkFactory` backed by a shared persistent multiplexed TCP
/// pool and [`SharedPeerTransport`] admission controller.
#[derive(Clone)]
pub struct TcpRaftNetworkFactory {
    group: GroupKind,
    transport: SharedPeerTransport,
    pool: Arc<PeerConnectionPool>,
    wire_config: RaftWireConfig,
}

impl TcpRaftNetworkFactory {
    pub fn new(
        local_node_id: RaftNodeId,
        cluster_id: [u8; 16],
        group: GroupKind,
        peer_addrs: BTreeMap<RaftNodeId, SocketAddr>,
        transport_config: SharedPeerTransportConfig,
        wire_config: RaftWireConfig,
    ) -> Result<Self, WireError> {
        Self::new_with_tls(local_node_id, cluster_id, group, peer_addrs, transport_config, wire_config, None)
    }

    pub fn new_with_tls(
        local_node_id: RaftNodeId,
        cluster_id: [u8; 16],
        group: GroupKind,
        peer_addrs: BTreeMap<RaftNodeId, SocketAddr>,
        transport_config: SharedPeerTransportConfig,
        wire_config: RaftWireConfig,
        tls: Option<RaftWireTlsConfig>,
    ) -> Result<Self, WireError> {
        let transport_config = transport_config
            .validate()
            .map_err(|e| WireError::InvalidConfig(e.to_string()))?;
        let wire_config = wire_config.validate()?;
        let remote_peers: BTreeMap<RaftNodeId, SocketAddr> = peer_addrs
            .into_iter()
            .filter(|(id, _)| *id != local_node_id)
            .collect();
        let transport = SharedPeerTransport::new(remote_peers.keys().copied(), transport_config)
            .map_err(|e| WireError::InvalidConfig(e.to_string()))?;
        let pool = Arc::new(PeerConnectionPool::new_with_tls(
            local_node_id,
            cluster_id,
            remote_peers,
            transport_config.connection_pool_width,
            wire_config,
            tls,
        )?);
        Ok(Self {
            group,
            transport,
            pool,
            wire_config,
        })
    }

    pub fn from_shared(
        group: GroupKind,
        transport: SharedPeerTransport,
        pool: Arc<PeerConnectionPool>,
        wire_config: RaftWireConfig,
    ) -> Result<Self, WireError> {
        let wire_config = wire_config.validate()?;
        Ok(Self {
            group,
            transport,
            pool,
            wire_config,
        })
    }

    pub fn for_group(&self, group: GroupKind) -> Self {
        Self {
            group,
            transport: self.transport.clone(),
            pool: Arc::clone(&self.pool),
            wire_config: self.wire_config.clone(),
        }
    }

    pub fn transport(&self) -> &SharedPeerTransport {
        &self.transport
    }

    pub fn pool(&self) -> &Arc<PeerConnectionPool> {
        &self.pool
    }

    pub fn wire_config(&self) -> RaftWireConfig {
        self.wire_config.clone()
    }
}

pub struct TcpRaftNetworkConnection {
    target: RaftNodeId,
    group: GroupKind,
    transport: SharedPeerTransport,
    pool: Arc<PeerConnectionPool>,
    wire_config: RaftWireConfig,
}

impl RaftNetworkFactory<HomeKvRaftConfig> for TcpRaftNetworkFactory {
    type Network = TcpRaftNetworkConnection;

    async fn new_client(&mut self, target: RaftNodeId, _node: &RaftNode) -> Self::Network {
        TcpRaftNetworkConnection {
            target,
            group: self.group,
            transport: self.transport.clone(),
            pool: Arc::clone(&self.pool),
            wire_config: self.wire_config.clone(),
        }
    }
}

impl RaftNetwork<HomeKvRaftConfig> for TcpRaftNetworkConnection {
    async fn append_entries(
        &mut self,
        req: AppendEntriesRequest<HomeKvRaftConfig>,
        _option: RPCOption,
    ) -> RpcResult<AppendEntriesResponse<RaftNodeId>> {
        let payload =
            encode_payload(&req, GroupRpcKind::AppendEntries, &self.wire_config)
                .map_err(wire_err_to_rpc_err)?;
        let resp_bytes = self
            .pool
            .send_rpc(
                &self.transport,
                self.group,
                GroupRpcKind::AppendEntries,
                self.target,
                payload,
            )
            .await
            .map_err(wire_err_to_rpc_err)?;
        let resp: Result<AppendEntriesResponse<RaftNodeId>, RaftError<RaftNodeId>> =
            decode_payload(&resp_bytes, GroupRpcKind::AppendEntries, &self.wire_config)
                .map_err(wire_err_to_rpc_err)?;
        resp.map_err(|err| RPCError::RemoteError(RemoteError::new(self.target, err)))
    }

    async fn vote(
        &mut self,
        req: VoteRequest<RaftNodeId>,
        _option: RPCOption,
    ) -> RpcResult<VoteResponse<RaftNodeId>> {
        let payload = encode_payload(&req, GroupRpcKind::Vote, &self.wire_config)
            .map_err(wire_err_to_rpc_err)?;
        let resp_bytes = self
            .pool
            .send_rpc(
                &self.transport,
                self.group,
                GroupRpcKind::Vote,
                self.target,
                payload,
            )
            .await
            .map_err(wire_err_to_rpc_err)?;
        let resp: Result<VoteResponse<RaftNodeId>, RaftError<RaftNodeId>> =
            decode_payload(&resp_bytes, GroupRpcKind::Vote, &self.wire_config)
                .map_err(wire_err_to_rpc_err)?;
        resp.map_err(|err| RPCError::RemoteError(RemoteError::new(self.target, err)))
    }

    #[allow(deprecated)]
    async fn install_snapshot(
        &mut self,
        req: InstallSnapshotRequest<HomeKvRaftConfig>,
        _option: RPCOption,
    ) -> RpcResult<InstallSnapshotResponse<RaftNodeId>, RaftError<RaftNodeId, InstallSnapshotError>>
    {
        let payload = encode_payload(&req, GroupRpcKind::InstallSnapshot, &self.wire_config)
            .map_err(wire_err_to_rpc_err)?;
        let resp_bytes = self
            .pool
            .send_rpc(
                &self.transport,
                self.group,
                GroupRpcKind::InstallSnapshot,
                self.target,
                payload,
            )
            .await
            .map_err(wire_err_to_rpc_err)?;
        let resp: Result<
            InstallSnapshotResponse<RaftNodeId>,
            RaftError<RaftNodeId, InstallSnapshotError>,
        > = decode_payload(&resp_bytes, GroupRpcKind::InstallSnapshot, &self.wire_config)
            .map_err(wire_err_to_rpc_err)?;
        resp.map_err(|err| RPCError::RemoteError(RemoteError::new(self.target, err)))
    }
}

/// Multi-group inbound Raft RPC dispatcher enforcing `"HKRW"` header checks,
/// peer identity validation, and frame caps before decoding payloads.
pub struct RemotePeerRaftRpcHandler {
    local_node_id: RaftNodeId,
    cluster_id: [u8; 16],
    known_peers: BTreeSet<RaftNodeId>,
    wire_config: RaftWireConfig,
    default_group_id: GroupId,
    groups: RwLock<BTreeMap<GroupId, Arc<dyn RaftRpcHandler>>>,
    rejected_frames: AtomicU64,
    decode_errors: AtomicU64,
    unknown_group_errors: AtomicU64,
    dispatched_rpcs: AtomicU64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RemotePeerHandlerMetrics {
    pub rejected_frames: u64,
    pub decode_errors: u64,
    pub unknown_group_errors: u64,
    pub dispatched_rpcs: u64,
}

impl RemotePeerRaftRpcHandler {
    pub fn new(
        local_node_id: RaftNodeId,
        cluster_id: [u8; 16],
        known_peers: impl IntoIterator<Item = RaftNodeId>,
        wire_config: RaftWireConfig,
        default_group_id: GroupId,
    ) -> Result<Self, WireError> {
        let wire_config = wire_config.validate()?;
        let _ = group_kind_from_id(default_group_id)?;
        let known_peers = known_peers
            .into_iter()
            .filter(|id| *id != local_node_id)
            .collect();
        Ok(Self {
            local_node_id,
            cluster_id,
            known_peers,
            wire_config,
            default_group_id,
            groups: RwLock::new(BTreeMap::new()),
            rejected_frames: AtomicU64::new(0),
            decode_errors: AtomicU64::new(0),
            unknown_group_errors: AtomicU64::new(0),
            dispatched_rpcs: AtomicU64::new(0),
        })
    }

    pub fn register_group(
        &self,
        group_id: GroupId,
        handler: Arc<dyn RaftRpcHandler>,
    ) -> Result<(), WireError> {
        let _ = group_kind_from_id(group_id)?;
        self.groups
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(group_id, handler);
        Ok(())
    }

    pub fn unregister_group(&self, group_id: GroupId) {
        self.groups
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&group_id);
    }

    pub fn metrics(&self) -> RemotePeerHandlerMetrics {
        RemotePeerHandlerMetrics {
            rejected_frames: self.rejected_frames.load(Ordering::Relaxed),
            decode_errors: self.decode_errors.load(Ordering::Relaxed),
            unknown_group_errors: self.unknown_group_errors.load(Ordering::Relaxed),
            dispatched_rpcs: self.dispatched_rpcs.load(Ordering::Relaxed),
        }
    }

    pub fn validate_request_header(&self, header: &FrameHeader) -> Result<usize, WireError> {
        header
            .validate_request(
                &self.cluster_id,
                &self.known_peers,
                self.local_node_id,
                &self.wire_config,
            )
            .inspect_err(|_| {
                self.rejected_frames.fetch_add(1, Ordering::Relaxed);
            })
    }

    fn lookup_group(&self, group_id: GroupId) -> Result<Arc<dyn RaftRpcHandler>, WireError> {
        self.groups
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&group_id)
            .cloned()
            .ok_or_else(|| {
                self.unknown_group_errors.fetch_add(1, Ordering::Relaxed);
                WireError::UnknownGroup(group_id)
            })
    }

    pub async fn dispatch_validated_request(
        &self,
        header: &FrameHeader,
        payload: &[u8],
    ) -> Result<Vec<u8>, WireError> {
        let handler = self.lookup_group(header.group_id)?;
        let resp_bytes = match header.kind {
            GroupRpcKind::AppendEntries => {
                let req: AppendEntriesRequest<HomeKvRaftConfig> =
                    decode_payload(payload, header.kind, &self.wire_config).inspect_err(|_| {
                        self.decode_errors.fetch_add(1, Ordering::Relaxed);
                    })?;
                self.dispatched_rpcs.fetch_add(1, Ordering::Relaxed);
                let resp = handler.append_entries(req).await;
                encode_payload(&resp, header.kind, &self.wire_config)?
            }
            GroupRpcKind::Vote => {
                let req: VoteRequest<RaftNodeId> =
                    decode_payload(payload, header.kind, &self.wire_config).inspect_err(|_| {
                        self.decode_errors.fetch_add(1, Ordering::Relaxed);
                    })?;
                self.dispatched_rpcs.fetch_add(1, Ordering::Relaxed);
                let resp = handler.vote(req).await;
                encode_payload(&resp, header.kind, &self.wire_config)?
            }
            GroupRpcKind::InstallSnapshot => {
                let req: InstallSnapshotRequest<HomeKvRaftConfig> =
                    decode_payload(payload, header.kind, &self.wire_config).inspect_err(|_| {
                        self.decode_errors.fetch_add(1, Ordering::Relaxed);
                    })?;
                self.dispatched_rpcs.fetch_add(1, Ordering::Relaxed);
                let resp = handler.install_snapshot(req).await;
                encode_payload(&resp, header.kind, &self.wire_config)?
            }
        };
        Ok(resp_bytes)
    }

    pub async fn validate_and_dispatch(
        &self,
        header: &FrameHeader,
        payload: &[u8],
    ) -> Result<Vec<u8>, WireError> {
        let expected_len = self.validate_request_header(header)?;
        if payload.len() != expected_len {
            self.rejected_frames.fetch_add(1, Ordering::Relaxed);
            return Err(WireError::Codec(format!(
                "payload length mismatch: header={expected_len}, actual={}",
                payload.len()
            )));
        }
        self.dispatch_validated_request(header, payload).await
    }
}

#[async_trait]
impl RaftRpcHandler for RemotePeerRaftRpcHandler {
    async fn append_entries(
        &self,
        req: AppendEntriesRequest<HomeKvRaftConfig>,
    ) -> Result<AppendEntriesResponse<RaftNodeId>, RaftError<RaftNodeId>> {
        match self.lookup_group(self.default_group_id) {
            Ok(h) => {
                self.dispatched_rpcs.fetch_add(1, Ordering::Relaxed);
                h.append_entries(req).await
            }
            Err(_) => Err(RaftError::Fatal(openraft::error::Fatal::Stopped)),
        }
    }

    async fn vote(
        &self,
        req: VoteRequest<RaftNodeId>,
    ) -> Result<VoteResponse<RaftNodeId>, RaftError<RaftNodeId>> {
        match self.lookup_group(self.default_group_id) {
            Ok(h) => {
                self.dispatched_rpcs.fetch_add(1, Ordering::Relaxed);
                h.vote(req).await
            }
            Err(_) => Err(RaftError::Fatal(openraft::error::Fatal::Stopped)),
        }
    }

    async fn install_snapshot(
        &self,
        req: InstallSnapshotRequest<HomeKvRaftConfig>,
    ) -> Result<InstallSnapshotResponse<RaftNodeId>, RaftError<RaftNodeId, InstallSnapshotError>>
    {
        match self.lookup_group(self.default_group_id) {
            Ok(h) => {
                self.dispatched_rpcs.fetch_add(1, Ordering::Relaxed);
                h.install_snapshot(req).await
            }
            Err(_) => Err(RaftError::Fatal(openraft::error::Fatal::Stopped)),
        }
    }
}

/// Running inbound `"HKRW"` TCP RPC server handle.
pub struct RaftWireServerHandle {
    local_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    task: Option<JoinHandle<()>>,
}

impl RaftWireServerHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn shutdown(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for RaftWireServerHandle {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Spawn the inbound `"HKRW"` TCP listener serving `handler` over persistent
/// multiplexed peer connections with `TCP_NODELAY`, `64 KiB` buffered reads,
/// and batched `64 KiB` writes.
pub fn spawn_raft_wire_server(
    listener: TcpListener,
    handler: Arc<RemotePeerRaftRpcHandler>,
    wire_config: RaftWireConfig,
) -> Result<RaftWireServerHandle, WireError> {
    spawn_raft_wire_server_with_tls(listener, handler, wire_config, None)
}

/// Spawn the inbound `"HKRW"` TCP listener with optional mutual TLS enforcement.
pub fn spawn_raft_wire_server_with_tls(
    listener: TcpListener,
    handler: Arc<RemotePeerRaftRpcHandler>,
    wire_config: RaftWireConfig,
    tls: Option<RaftWireTlsConfig>,
) -> Result<RaftWireServerHandle, WireError> {
    let wire_config = wire_config.validate()?;
    if let Some(tls_cfg) = &tls {
        tls_cfg.validate()?;
    }
    let local_addr = listener
        .local_addr()
        .map_err(|e| WireError::Io(e.to_string()))?;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let conn_sem = Arc::new(Semaphore::new(wire_config.max_inbound_connections));

    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    match accepted {
                        Ok((stream, peer_addr)) => {
                            if let Err(err) = stream.set_nodelay(true) {
                                log::warn!("raft_wire set_nodelay failed for {peer_addr}: {err}");
                                drop(stream);
                                continue;
                            }
                            let Ok(permit) = conn_sem.clone().try_acquire_owned() else {
                                log::warn!("raft_wire inbound connection cap reached; dropping {peer_addr}");
                                drop(stream);
                                continue;
                            };
                            let conn_handler = Arc::clone(&handler);
                            let mut conn_shutdown = shutdown_rx.clone();
                            let conn_wire_config = wire_config;
                            let conn_tls = tls.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                if let Some(tls) = conn_tls {
                                    if *conn_shutdown.borrow() {
                                        return;
                                    }
                                    let timeout_ms = tls.handshake_timeout.as_millis() as u64;
                                    let accept_res = tokio::select! {
                                        changed = conn_shutdown.changed() => {
                                            if changed.is_err() || *conn_shutdown.borrow() {
                                                return;
                                            }
                                            return;
                                        }
                                        res = tokio::time::timeout(
                                            tls.handshake_timeout,
                                            tls.acceptor.accept_tcp(stream),
                                        ) => res,
                                    };
                                    let (tls_stream, peer_identity) = match accept_res {
                                        Ok(Ok(pair)) => pair,
                                        Ok(Err(err)) => {
                                            log::warn!(
                                                "raft_wire rejected peer {peer_addr} during mTLS handshake: {err}"
                                            );
                                            return;
                                        }
                                        Err(_) => {
                                            log::warn!(
                                                "raft_wire peer {peer_addr} mTLS handshake timed out after {timeout_ms}ms"
                                            );
                                            return;
                                        }
                                    };
                                    if peer_identity.is_none() {
                                        log::warn!(
                                            "raft_wire rejected peer {peer_addr}: missing verified mTLS identity"
                                        );
                                        return;
                                    }
                                    handle_server_connection(
                                        tls_stream,
                                        conn_handler,
                                        conn_wire_config,
                                        &mut conn_shutdown,
                                    )
                                    .await;
                                } else {
                                    handle_server_connection(
                                        stream,
                                        conn_handler,
                                        conn_wire_config,
                                        &mut conn_shutdown,
                                    )
                                    .await;
                                }
                            });
                        }
                        Err(err) => {
                            log::warn!("raft_wire accept error: {err}");
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    }
                }
            }
        }
    });

    Ok(RaftWireServerHandle {
        local_addr,
        shutdown_tx,
        task: Some(task),
    })
}

async fn handle_server_connection<S>(
    stream: S,
    handler: Arc<RemotePeerRaftRpcHandler>,
    wire_config: RaftWireConfig,
    shutdown_rx: &mut watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (read_half, write_half) = tokio::io::split(stream);
    let (writer_tx, writer_rx) = mpsc::channel::<OutboundFrame>(wire_config.writer_channel_capacity);
    let closed = Arc::new(AtomicBool::new(false));
    let writer_closed = Arc::clone(&closed);
    let writer_task = tokio::spawn(run_batched_writer(
        write_half,
        writer_rx,
        wire_config.write_buf_bytes,
        wire_config.io_timeout,
        move || {
            writer_closed.store(true, Ordering::Release);
        },
    ));

    let req_sem = Arc::new(Semaphore::new(wire_config.max_concurrent_requests_per_conn));
    let mut reader = BufReader::with_capacity(wire_config.read_buf_bytes, read_half);

    loop {
        if closed.load(Ordering::Acquire) {
            break;
        }
        let raw_header = tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            res = read_frame_header(&mut reader, wire_config.io_timeout) => match res {
                Ok(Some(raw)) => raw,
                Ok(None) => break,
                Err(err) => {
                    log::debug!("raft_wire closing connection on header read error: {err}");
                    break;
                }
            }
        };

        let header = match FrameHeader::decode(&raw_header) {
            Ok(h) => h,
            Err(err) => {
                handler.rejected_frames.fetch_add(1, Ordering::Relaxed);
                log::warn!("raft_wire rejected malformed header: {err}");
                break;
            }
        };

        let payload_len = match handler.validate_request_header(&header) {
            Ok(len) => len,
            Err(err) => {
                log::warn!("raft_wire rejected request header: {err}");
                break;
            }
        };

        let body = match read_frame_body(&mut reader, payload_len, wire_config.io_timeout).await {
            Ok(body) => body,
            Err(err) => {
                log::debug!("raft_wire closing connection on body read error: {err}");
                break;
            }
        };

        let permit = match tokio::time::timeout(
            wire_config.io_timeout,
            req_sem.clone().acquire_owned(),
        )
        .await
        {
            Ok(Ok(permit)) => permit,
            _ => {
                log::warn!("raft_wire per-connection concurrency limit reached");
                break;
            }
        };

        let task_handler = Arc::clone(&handler);
        let task_writer = writer_tx.clone();
        let task_closed = Arc::clone(&closed);
        tokio::spawn(async move {
            let _permit = permit;
            if task_closed.load(Ordering::Acquire) {
                return;
            }
            match task_handler.dispatch_validated_request(&header, &body).await {
                Ok(resp_payload) => {
                    let resp_header = FrameHeader {
                        msg_class: FrameMsgClass::Response,
                        kind: header.kind,
                        cluster_id: task_handler.cluster_id,
                        group_id: header.group_id,
                        source_node_id: task_handler.local_node_id,
                        target_node_id: header.source_node_id,
                        request_id: header.request_id,
                        payload_len: resp_payload.len() as u32,
                    };
                    let frame = OutboundFrame {
                        bytes: encode_frame(&resp_header, &resp_payload),
                    };
                    let _ = tokio::time::timeout(wire_config.io_timeout, task_writer.send(frame))
                        .await;
                }
                Err(err) => {
                    log::warn!(
                        "raft_wire dispatch failed for group={} kind={:?} req={}: {err}",
                        header.group_id,
                        header.kind,
                        header.request_id
                    );
                }
            }
        });
    }

    closed.store(true, Ordering::Release);
    drop(writer_tx);
    let _ = tokio::time::timeout(wire_config.io_timeout, writer_task).await;
}

/// Configuration for a single-identity [`MultiProcessRaftNode`].
#[derive(Clone, Debug)]
pub struct MultiProcessRaftConfig {
    pub local_node_id: RaftNodeId,
    pub cluster_id: [u8; 16],
    pub catalog_voters: [RaftNodeId; 3],
    pub peer_addrs: BTreeMap<RaftNodeId, SocketAddr>,
    pub data_endpoints: BTreeMap<RaftNodeId, String>,
    pub peer_bind: SocketAddr,
    pub data_dir: PathBuf,
    pub shards: Vec<u16>,
    pub drive_interval: Duration,
    pub reconcile_interval: Duration,
    pub max_concurrent_movements: usize,
    pub per_node_max_concurrent: usize,
    pub heartbeat_ms: u64,
    pub election_min_ms: u64,
    pub election_max_ms: u64,
    pub wire: RaftWireConfig,
    pub transport: SharedPeerTransportConfig,
    pub raft_peer_tls: Option<RaftWireTlsConfig>,
}

impl MultiProcessRaftConfig {
    pub fn validate(&self) -> Result<(), MultiProcessRaftError> {
        if self.peer_addrs.len() < 3 {
            return Err(MultiProcessRaftError::InvalidConfig(
                "at least 3 cluster peers are required".into(),
            ));
        }
        if !self.peer_addrs.contains_key(&self.local_node_id) {
            return Err(MultiProcessRaftError::InvalidConfig(format!(
                "local_node_id {} is missing from peer_addrs",
                self.local_node_id
            )));
        }
        let mut voters = BTreeSet::new();
        for voter in self.catalog_voters {
            if !voters.insert(voter) {
                return Err(MultiProcessRaftError::InvalidConfig(format!(
                    "duplicate catalog voter {voter}"
                )));
            }
            if !self.peer_addrs.contains_key(&voter) {
                return Err(MultiProcessRaftError::InvalidConfig(format!(
                    "catalog voter {voter} is missing from peer_addrs"
                )));
            }
        }
        if self.shards.is_empty() {
            return Err(MultiProcessRaftError::InvalidConfig(
                "shards must not be empty".into(),
            ));
        }
        for &shard in &self.shards {
            if shard >= LOGICAL_SHARD_COUNT {
                return Err(MultiProcessRaftError::InvalidConfig(format!(
                    "shard {shard} out of range 0..{LOGICAL_SHARD_COUNT}"
                )));
            }
        }
        if self.drive_interval.is_zero() || self.reconcile_interval.is_zero() {
            return Err(MultiProcessRaftError::InvalidConfig(
                "drive_interval and reconcile_interval must be positive".into(),
            ));
        }
        if self.max_concurrent_movements == 0 || self.per_node_max_concurrent == 0 {
            return Err(MultiProcessRaftError::InvalidConfig(
                "movement admission limits must be positive".into(),
            ));
        }
        if self.election_min_ms > self.election_max_ms {
            return Err(MultiProcessRaftError::InvalidConfig(
                "election_min_ms must not exceed election_max_ms".into(),
            ));
        }
        self.wire
            .validate()
            .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?;
        if let Some(tls) = &self.raft_peer_tls {
            tls.validate()
                .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?;
        }
        self.transport
            .validate()
            .map_err(|e| MultiProcessRaftError::InvalidConfig(e.to_string()))?;
        Ok(())
    }

    /// Returns the optional mutual-TLS configuration applied to `"HKRW"` peer RPCs.
    pub fn raft_peer_tls(&self) -> Option<&RaftWireTlsConfig> {
        self.raft_peer_tls.as_ref()
    }
}

/// Errors produced by [`MultiProcessRaftNode`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MultiProcessRaftError {
    InvalidConfig(String),
    Io(String),
    Wire(String),
    Raft(String),
    Catalog(String),
    Admission(String),
}

impl fmt::Display for MultiProcessRaftError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(msg) => write!(f, "multi-process raft config: {msg}"),
            Self::Io(msg) => write!(f, "multi-process raft I/O: {msg}"),
            Self::Wire(msg) => write!(f, "multi-process raft wire: {msg}"),
            Self::Raft(msg) => write!(f, "multi-process raft: {msg}"),
            Self::Catalog(msg) => write!(f, "multi-process raft catalog: {msg}"),
            Self::Admission(msg) => write!(f, "multi-process raft admission: {msg}"),
        }
    }
}

impl Error for MultiProcessRaftError {}

struct LocalReplica {
    raft: Raft<HomeKvRaftConfig>,
    state_machine: Arc<HomeKvStateMachine>,
    log_store: HomeKvRaftLogStore,
}

async fn initialize_once(
    raft: &Raft<HomeKvRaftConfig>,
    members: BTreeMap<RaftNodeId, RaftNode>,
    what: &str,
) -> Result<(), MultiProcessRaftError> {
    match raft.initialize(members).await {
        Ok(_) | Err(RaftError::APIError(InitializeError::NotAllowed(_))) => Ok(()),
        Err(err) => Err(MultiProcessRaftError::Raft(format!("{what} init: {err:?}"))),
    }
}

/// Single-identity multi-process Raft node hosting one `local_node_id`:
/// disk-backed catalog + shard groups, inbound `"HKRW"` TCP RPC server, shared
/// outbound multiplexed connection pool, `LiveMembershipOperator` +
/// `MovementDriver`, and `PlacementNodeDataPlaneHandler`.
pub struct MultiProcessRaftNode {
    local_node_id: RaftNodeId,
    data_endpoints: BTreeMap<RaftNodeId, String>,
    catalog: PlacementCatalogGroup,
    catalog_raft: Raft<HomeKvRaftConfig>,
    groups: BTreeMap<u16, LocalReplica>,
    transport: SharedPeerTransport,
    pool: Arc<PeerConnectionPool>,
    rpc_handler: Arc<RemotePeerRaftRpcHandler>,
    rpc_server: Option<RaftWireServerHandle>,
    peer_tls: Option<RaftWireTlsConfig>,
    movement_metrics: BTreeMap<u16, MovementMetrics>,
    observers: BTreeMap<u16, HomeKvReplicaObserver>,
    redirect_metrics: RouteRedirectMetrics,
    shards: Vec<u16>,
    drive_task: Option<JoinHandle<()>>,
}

impl MultiProcessRaftNode {
    /// Bind `config.peer_bind` and start the node.
    pub async fn start(config: MultiProcessRaftConfig) -> Result<Self, MultiProcessRaftError> {
        config.validate()?;
        let listener = TcpListener::bind(config.peer_bind)
            .await
            .map_err(|e| MultiProcessRaftError::Io(e.to_string()))?;
        Self::start_with_listener(config, listener).await
    }

    /// Start the node on an already-bound inbound peer TCP listener (useful for
    /// ephemeral port `0` tests and zero-race CLI startup).
    pub async fn start_with_listener(
        config: MultiProcessRaftConfig,
        peer_listener: TcpListener,
    ) -> Result<Self, MultiProcessRaftError> {
        config.validate()?;
        let local_id = config.local_node_id;
        let peer_tls = config.raft_peer_tls.clone();
        std::fs::create_dir_all(&config.data_dir)
            .map_err(|e| MultiProcessRaftError::Io(e.to_string()))?;

        let raft_config = Arc::new(
            Config {
                cluster_name: "homekv-placement-multiprocess".to_string(),
                heartbeat_interval: config.heartbeat_ms,
                election_timeout_min: config.election_min_ms,
                election_timeout_max: config.election_max_ms,
                ..Default::default()
            }
            .validate()
            .map_err(|e| MultiProcessRaftError::Raft(e.to_string()))?,
        );

        let remote_peers: BTreeMap<RaftNodeId, SocketAddr> = config
            .peer_addrs
            .iter()
            .filter(|(&id, _)| id != local_id)
            .map(|(&id, &addr)| (id, addr))
            .collect();

        let transport = SharedPeerTransport::new(remote_peers.keys().copied(), config.transport)
            .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?;
        let pool = Arc::new(
            PeerConnectionPool::new_with_tls(
                local_id,
                config.cluster_id,
                remote_peers.clone(),
                config.transport.connection_pool_width,
                config.wire,
                peer_tls.clone(),
            )
            .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?,
        );
        let rpc_handler = Arc::new(
            RemotePeerRaftRpcHandler::new(
                local_id,
                config.cluster_id,
                remote_peers.keys().copied(),
                config.wire.clone(),
                PLACEMENT_CATALOG_GROUP_ID,
            )
            .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?,
        );

        // --- catalog group (GroupId 0) ------------------------------------
        let catalog_dir = config.data_dir.join("catalog");
        std::fs::create_dir_all(&catalog_dir)
            .map_err(|e| MultiProcessRaftError::Io(e.to_string()))?;
        let catalog_store_path = catalog_dir.join(format!("node-{local_id}.raft"));
        let catalog_existed = catalog_store_path.exists();
        let catalog_store = HomeKvRaftLogStore::open(&catalog_store_path)
            .map_err(|e| MultiProcessRaftError::Io(e.to_string()))?;
        let catalog_sm = Arc::new(HomeKvStateMachine::default());
        let catalog_factory = TcpRaftNetworkFactory::from_shared(
            GroupKind::PlacementCatalog,
            transport.clone(),
            Arc::clone(&pool),
            config.wire.clone(),
        )
        .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?;
        let catalog_raft = Raft::new(
            local_id,
            raft_config.clone(),
            catalog_factory,
            catalog_store,
            (*catalog_sm).clone(),
        )
        .await
        .map_err(|e| MultiProcessRaftError::Raft(format!("catalog raft::new: {e:?}")))?;
        rpc_handler
            .register_group(PLACEMENT_CATALOG_GROUP_ID, Arc::new(catalog_raft.clone()))
            .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?;
        let catalog = PlacementCatalogGroup::new(catalog_raft.clone(), (*catalog_sm).clone());

        // --- data groups (one per configured shard) ------------------------
        let admission = MovementWorkAdmission::new(MovementWorkConfig {
            cluster_max_concurrent: config.max_concurrent_movements,
            per_node_max_concurrent: config.per_node_max_concurrent,
        })
        .map_err(|e| MultiProcessRaftError::Admission(e.to_string()))?;

        let mut groups = BTreeMap::new();
        let mut drivers = BTreeMap::new();
        let mut movement_metrics = BTreeMap::new();
        let mut observers = BTreeMap::new();
        let mut shard_existed = BTreeMap::new();
        let mut shard_rafts = BTreeMap::new();

        for &shard_id in &config.shards {
            let group_dir = config
                .data_dir
                .join("groups")
                .join(format!("{shard_id:04}"));
            std::fs::create_dir_all(&group_dir)
                .map_err(|e| MultiProcessRaftError::Io(e.to_string()))?;
            let store_path = group_dir.join(format!("node-{local_id}.raft"));
            shard_existed.insert(shard_id, store_path.exists());
            let store = HomeKvRaftLogStore::open(&store_path)
                .map_err(|e| MultiProcessRaftError::Io(e.to_string()))?;
            let sm = Arc::new(HomeKvStateMachine::default());
            let group_kind = GroupKind::Data { shard_id };
            let group_id = group_kind
                .group_id()
                .map_err(|e| MultiProcessRaftError::InvalidConfig(e.to_string()))?;
            let factory = TcpRaftNetworkFactory::from_shared(
                group_kind,
                transport.clone(),
                Arc::clone(&pool),
                config.wire.clone(),
            )
            .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?;
            let raft = Raft::new(
                local_id,
                raft_config.clone(),
                factory,
                store.clone(),
                (*sm).clone(),
            )
            .await
            .map_err(|e| {
                MultiProcessRaftError::Raft(format!("shard {shard_id} raft::new: {e:?}"))
            })?;
            rpc_handler
                .register_group(group_id, Arc::new(raft.clone()))
                .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?;

            let operator = LiveMembershipOperator::new(raft.clone(), sm.clone());
            let janitor: Arc<dyn LocalReplicaJanitor> =
                Arc::new(FsReplicaJanitor::new(config.data_dir.clone(), local_id));
            let driver = MovementDriver::new(
                MovementDriverConfig {
                    local_node_id: local_id,
                    work_node_id: local_id,
                    ..MovementDriverConfig::default()
                },
                operator,
                catalog.clone(),
                Some(janitor),
                admission.clone(),
            );
            movement_metrics.insert(shard_id, driver.metrics());
            observers.insert(
                shard_id,
                HomeKvReplicaObserver::new(raft.clone(), store.clone(), (*sm).clone()),
            );
            shard_rafts.insert(shard_id, raft.clone());
            drivers.insert(shard_id, driver);
            groups.insert(
                shard_id,
                LocalReplica {
                    raft,
                    state_machine: sm,
                    log_store: store,
                },
            );
        }

        // Start accepting inbound peer RPCs before calling `initialize()`.
        let rpc_server = spawn_raft_wire_server_with_tls(
            peer_listener,
            Arc::clone(&rpc_handler),
            config.wire,
            peer_tls.clone(),
        )
                .map_err(|e| MultiProcessRaftError::Wire(e.to_string()))?;

        // Only the designated bootstrap coordinator initializes a fresh catalog.
        if !catalog_existed && local_id == config.catalog_voters[0] {
            let catalog_membership: BTreeMap<RaftNodeId, RaftNode> = config
                .catalog_voters
                .iter()
                .map(|id| (*id, RaftNode::new(config.peer_addrs[id].to_string())))
                .collect();
            initialize_once(&catalog_raft, catalog_membership, "catalog").await?;
        }

        // Background bootstrap + movement/reconcile drive loop so HTTP health
        // and peer RPCs remain responsive regardless of process start order.
        let eligible_nodes: Vec<EligibleNode> = config
            .peer_addrs
            .iter()
            .map(|(id, addr)| EligibleNode {
                node_id: *id,
                raft_endpoint: addr.to_string(),
                failure_domain: format!("fd-{id}"),
            })
            .collect();
        let peer_addrs = config.peer_addrs.clone();
        let cluster_id = config.cluster_id;
        let shards = config.shards.clone();
        let drive_interval = config.drive_interval;
        let reconcile_interval = config.reconcile_interval;
        let catalog_for_loop = catalog.clone();
        let catalog_raft_for_loop = catalog_raft.clone();
        let drivers = Arc::new(drivers);
        let shard_rafts = Arc::new(shard_rafts);
        let mut init_pending: BTreeSet<u16> = shard_existed
            .into_iter()
            .filter_map(|(s, existed)| (!existed).then_some(s))
            .collect();
        let bootstrap_poll = drive_interval.min(Duration::from_millis(100));

        let drive_task = tokio::spawn(async move {
            let mut bootstrap_done = false;
            let mut bootstrap_conflict = false;
            let mut bootstrap_tick = interval(bootstrap_poll);
            let mut drive_tick = interval(drive_interval);
            let mut reconcile_tick = interval(reconcile_interval);
            loop {
                tokio::select! {
                    _ = bootstrap_tick.tick(), if !bootstrap_done || !init_pending.is_empty() => {
                        if !bootstrap_done {
                            match catalog_for_loop.committed_state().await {
                                Ok(_) => {
                                    bootstrap_done = true;
                                }
                                Err(_) if !bootstrap_conflict
                                    && catalog_raft_for_loop.metrics().borrow().state == ServerState::Leader => {
                                    match catalog_for_loop.bootstrap(cluster_id, eligible_nodes.clone()).await {
                                        Ok(_) => bootstrap_done = true,
                                        Err(CatalogGroupError::ConflictingBootstrap) => {
                                            log::error!("multi-process raft catalog bootstrap conflict; failing closed");
                                            bootstrap_conflict = true;
                                        }
                                        Err(_) => {}
                                    }
                                }
                                Err(_) => {}
                            }
                        }
                        if bootstrap_done && !init_pending.is_empty() {
                            if let Ok(state) = catalog_for_loop.committed_state().await {
                                let remaining: Vec<u16> = init_pending.iter().copied().collect();
                                for shard_id in remaining {
                                    let Some(placement) = state.placements.get(&shard_id) else {
                                        continue;
                                    };
                                    if placement.voters[0] == local_id {
                                        if let Some(raft) = shard_rafts.get(&shard_id) {
                                            let members: BTreeMap<RaftNodeId, RaftNode> = placement
                                                .voters
                                                .iter()
                                                .filter_map(|id| {
                                                    peer_addrs
                                                        .get(id)
                                                        .map(|addr| (*id, RaftNode::new(addr.to_string())))
                                                })
                                                .collect();
                                            if members.len() == placement.voters.len() {
                                                if initialize_once(raft, members, &format!("shard {shard_id}"))
                                                    .await
                                                    .is_ok()
                                                {
                                                    init_pending.remove(&shard_id);
                                                }
                                            }
                                        }
                                    } else {
                                        init_pending.remove(&shard_id);
                                    }
                                }
                            }
                        }
                    }
                    _ = drive_tick.tick() => {
                        let Ok(state) = catalog_for_loop.committed_state().await else {
                            continue;
                        };
                        for &shard_id in &shards {
                            let has_pending = state
                                .placements
                                .get(&shard_id)
                                .is_some_and(|p| p.pending_movement.is_some());
                            if !has_pending {
                                continue;
                            }
                            if let Some(raft) = shard_rafts.get(&shard_id) {
                                let is_leader =
                                    raft.metrics().borrow().state == ServerState::Leader;
                                let leader_known =
                                    raft.metrics().borrow().current_leader.is_some();
                                if is_leader || !leader_known {
                                    if let Some(driver) = drivers.get(&shard_id) {
                                        let _ = driver.drive_shard(shard_id).await;
                                    }
                                }
                            }
                        }
                    }
                    _ = reconcile_tick.tick() => {
                        for driver in drivers.values() {
                            let _ = driver.reconcile_local_replicas().await;
                        }
                    }
                }
            }
        });

        Ok(Self {
            local_node_id: local_id,
            data_endpoints: config.data_endpoints,
            catalog,
            catalog_raft,
            groups,
            transport,
            pool,
            rpc_handler,
            rpc_server: Some(rpc_server),
            peer_tls,
            movement_metrics,
            observers,
            redirect_metrics: RouteRedirectMetrics::default(),
            shards: config.shards,
            drive_task: Some(drive_task),
        })
    }

    pub fn local_node_id(&self) -> RaftNodeId {
        self.local_node_id
    }

    pub fn peer_local_addr(&self) -> Option<SocketAddr> {
        self.rpc_server.as_ref().map(RaftWireServerHandle::local_addr)
    }

    pub fn raft_peer_tls(&self) -> Option<&RaftWireTlsConfig> {
        self.peer_tls.as_ref()
    }

    pub fn raft_peer_acceptor(&self) -> Option<&Arc<TlsServerAcceptor>> {
        self.peer_tls.as_ref().map(|tls| &tls.acceptor)
    }

    pub fn catalog(&self) -> &PlacementCatalogGroup {
        &self.catalog
    }

    pub fn catalog_raft(&self) -> &Raft<HomeKvRaftConfig> {
        &self.catalog_raft
    }

    pub fn transport(&self) -> &SharedPeerTransport {
        &self.transport
    }

    pub fn pool(&self) -> &Arc<PeerConnectionPool> {
        &self.pool
    }

    pub fn rpc_handler(&self) -> &Arc<RemotePeerRaftRpcHandler> {
        &self.rpc_handler
    }

    pub fn movement_metrics(&self, shard_id: u16) -> Option<&MovementMetrics> {
        self.movement_metrics.get(&shard_id)
    }

    pub fn replica_observer(&self, shard_id: u16) -> Option<&HomeKvReplicaObserver> {
        self.observers.get(&shard_id)
    }

    pub fn shards(&self) -> &[u16] {
        &self.shards
    }

    pub async fn committed_state(&self) -> Result<CatalogState, MultiProcessRaftError> {
        self.catalog
            .committed_state()
            .await
            .map_err(|e| MultiProcessRaftError::Catalog(e.to_string()))
    }

    /// Wait bounded by `timeout` until the placement catalog has committed state.
    pub async fn wait_for_catalog(&self, timeout: Duration) -> Result<CatalogState, MultiProcessRaftError> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(state) = self.catalog.committed_state().await {
                return Ok(state);
            }
            if Instant::now() >= deadline {
                return Err(MultiProcessRaftError::Catalog(
                    "timed out waiting for committed placement catalog".into(),
                ));
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    /// Leader identity observed by this node's Raft handle for `shard_id`, if any.
    pub fn group_leader(&self, shard_id: u16) -> Option<RaftNodeId> {
        self.groups
            .get(&shard_id)
            .and_then(|replica| replica.raft.metrics().borrow().current_leader)
    }

    /// Whether this local process currently leads `shard_id`.
    pub fn is_group_leader(&self, shard_id: u16) -> bool {
        self.groups
            .get(&shard_id)
            .is_some_and(|replica| replica.raft.metrics().borrow().state == ServerState::Leader)
    }

    pub fn group_raft(&self, shard_id: u16) -> Option<Raft<HomeKvRaftConfig>> {
        self.groups.get(&shard_id).map(|replica| replica.raft.clone())
    }

    pub fn group_state_machine(&self, shard_id: u16) -> Option<Arc<HomeKvStateMachine>> {
        self.groups
            .get(&shard_id)
            .map(|replica| replica.state_machine.clone())
    }

    pub fn group_log_store(&self, shard_id: u16) -> Option<HomeKvRaftLogStore> {
        self.groups
            .get(&shard_id)
            .map(|replica| replica.log_store.clone())
    }

    /// Build a [`PlacementNodeDataPlaneHandler`] serving this node's single
    /// `local_node_id` over its committed catalog and hosted shard groups.
    pub fn data_plane_handler(
        &self,
        max_inflight_per_shard: usize,
        clock: Arc<dyn Clock>,
    ) -> PlacementNodeDataPlaneHandler {
        let mut shard_handlers = BTreeMap::new();
        let mut shard_rafts = BTreeMap::new();
        for (&shard_id, replica) in &self.groups {
            let mut rafts = BTreeMap::new();
            rafts.insert(self.local_node_id, replica.raft.clone());
            shard_rafts.insert(shard_id, rafts);

            let handler = ReplicatedShardRequestHandler::new_with_clock(
                replica.raft.clone(),
                (*replica.state_machine).clone(),
                shard_id,
                max_inflight_per_shard,
                clock.clone(),
            );
            shard_handlers.insert(shard_id, handler);
        }
        PlacementNodeDataPlaneHandler::new(
            self.local_node_id,
            self.catalog.clone(),
            shard_handlers,
            shard_rafts,
            self.data_endpoints.clone(),
            self.redirect_metrics.clone(),
        )
    }

    /// Serve Compact Data Plane v1 + v2 on an already-bound listener.
    pub fn serve_data_plane_v2_listener(
        &self,
        listener: TcpListener,
        codec_limits: CodecLimitsV2,
        runtime_limits: RuntimeLimits,
        max_inflight_per_shard: usize,
        clock: Arc<dyn Clock>,
    ) -> Result<MultiProcessDataPlaneHandle, RuntimeError> {
        let runtime_limits = runtime_limits.validate()?;
        let local_addr = listener.local_addr()?;
        let handler = Arc::new(self.data_plane_handler(max_inflight_per_shard, clock));
        let metrics = Arc::new(DataPlaneV2Metrics::default());
        let task = tokio::spawn(serve_listener_v2_with_metrics(
            listener,
            Arc::clone(&handler),
            codec_limits,
            runtime_limits,
            Arc::clone(&metrics),
        ));
        Ok(MultiProcessDataPlaneHandle {
            local_addr,
            handler,
            metrics,
            task: Some(task),
        })
    }

    /// Stop background tasks, inbound RPC listener, and local Raft handles.
    pub async fn shutdown(mut self) {
        if let Some(drive) = self.drive_task.take() {
            drive.abort();
            let _ = drive.await;
        }
        if let Some(server) = self.rpc_server.take() {
            server.shutdown().await;
        }
        for (shard_id, replica) in std::mem::take(&mut self.groups) {
            if let Err(err) = replica.raft.shutdown().await {
                log::warn!("multi-process raft shard {shard_id} shutdown warning: {err:?}");
            }
        }
        if let Err(err) = self.catalog_raft.shutdown().await {
            log::warn!("multi-process raft catalog shutdown warning: {err:?}");
        }
    }
}

impl Drop for MultiProcessRaftNode {
    fn drop(&mut self) {
        if let Some(drive) = self.drive_task.take() {
            drive.abort();
        }
    }
}

/// Running Data Plane v2 listener handle attached to a [`MultiProcessRaftNode`].
pub struct MultiProcessDataPlaneHandle {
    local_addr: SocketAddr,
    handler: Arc<PlacementNodeDataPlaneHandler>,
    metrics: Arc<DataPlaneV2Metrics>,
    task: Option<JoinHandle<Result<(), RuntimeError>>>,
}

impl MultiProcessDataPlaneHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn handler(&self) -> &Arc<PlacementNodeDataPlaneHandler> {
        &self.handler
    }

    pub fn metrics(&self) -> &Arc<DataPlaneV2Metrics> {
        &self.metrics
    }

    pub fn totals(&self) -> DataPlaneV2Totals {
        self.metrics
            .snapshot()
            .with_ingress(&self.handler.ingress_metrics())
    }

    pub async fn shutdown(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for MultiProcessDataPlaneHandle {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use openraft::error::Fatal;
    use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, Vote};
    use std::sync::atomic::AtomicUsize;

    const TEST_CLUSTER: [u8; 16] = *b"homekv-wire-test";

    struct MockRaftHandler {
        calls: AtomicUsize,
        delay: Duration,
        return_remote_err: bool,
    }

    impl MockRaftHandler {
        fn new(delay: Duration, return_remote_err: bool) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                delay,
                return_remote_err,
            }
        }
    }

    #[async_trait]
    impl RaftRpcHandler for MockRaftHandler {
        async fn append_entries(
            &self,
            req: AppendEntriesRequest<HomeKvRaftConfig>,
        ) -> Result<AppendEntriesResponse<RaftNodeId>, RaftError<RaftNodeId>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if self.return_remote_err {
                return Err(RaftError::Fatal(Fatal::Stopped));
            }
            let _ = req;
            Ok(AppendEntriesResponse::Success)
        }

        async fn vote(
            &self,
            req: VoteRequest<RaftNodeId>,
        ) -> Result<VoteResponse<RaftNodeId>, RaftError<RaftNodeId>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            Ok(VoteResponse {
                vote: req.vote,
                vote_granted: true,
                last_log_id: req.last_log_id,
            })
        }

        async fn install_snapshot(
            &self,
            req: InstallSnapshotRequest<HomeKvRaftConfig>,
        ) -> Result<InstallSnapshotResponse<RaftNodeId>, RaftError<RaftNodeId, InstallSnapshotError>>
        {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            Ok(InstallSnapshotResponse { vote: req.vote })
        }
    }

    fn sample_header(kind: GroupRpcKind, payload_len: u32) -> FrameHeader {
        FrameHeader {
            msg_class: FrameMsgClass::Request,
            kind,
            cluster_id: TEST_CLUSTER,
            group_id: 1,
            source_node_id: 1,
            target_node_id: 2,
            request_id: 42,
            payload_len,
        }
    }

    fn test_rpc_option() -> RPCOption {
        RPCOption::new(Duration::from_secs(2))
    }

    fn sample_append() -> AppendEntriesRequest<HomeKvRaftConfig> {
        AppendEntriesRequest {
            vote: Vote::new(3, 1),
            prev_log_id: Some(LogId::new(CommittedLeaderId::new(2, 1), 5)),
            entries: vec![Entry {
                log_id: LogId::new(CommittedLeaderId::new(3, 1), 6),
                payload: EntryPayload::Blank,
            }],
            leader_commit: Some(LogId::new(CommittedLeaderId::new(2, 1), 5)),
        }
    }

    #[test]
    fn header_layout_and_round_trip_match_spec_0013() {
        for kind in [
            GroupRpcKind::AppendEntries,
            GroupRpcKind::Vote,
            GroupRpcKind::InstallSnapshot,
        ] {
            for msg_class in [FrameMsgClass::Request, FrameMsgClass::Response] {
                let hdr = FrameHeader {
                    msg_class,
                    kind,
                    cluster_id: TEST_CLUSTER,
                    group_id: 7,
                    source_node_id: 1,
                    target_node_id: 2,
                    request_id: 99,
                    payload_len: 1234,
                };
                let raw = hdr.encode();
                assert_eq!(raw.len(), RAFT_WIRE_HEADER_LEN);
                assert_eq!(&raw[0..4], b"HKRW");
                assert_eq!(raw[4], 1);
                assert_eq!(raw[7], 0);
                assert_eq!(&raw[8..24], &TEST_CLUSTER);
                assert_eq!(FrameHeader::decode(&raw).unwrap(), hdr);
            }
        }
    }

    #[test]
    fn header_decode_and_validation_fail_closed() {
        let cfg = RaftWireConfig::default();
        let peers = BTreeSet::from([1u64, 3u64]);

        let valid = sample_header(GroupRpcKind::AppendEntries, 16);
        assert_eq!(valid.validate_request(&TEST_CLUSTER, &peers, 2, &cfg).unwrap(), 16);

        // Bad magic
        let mut raw = valid.encode();
        raw[0] = b'X';
        assert!(matches!(FrameHeader::decode(&raw), Err(WireError::InvalidMagic(_))));

        // Bad version
        let mut raw = valid.encode();
        raw[4] = 2;
        assert!(matches!(FrameHeader::decode(&raw), Err(WireError::InvalidVersion(2))));

        // Invalid msg_class
        let mut raw = valid.encode();
        raw[5] = 9;
        assert!(matches!(FrameHeader::decode(&raw), Err(WireError::InvalidMsgClass(9))));

        // Invalid kind
        let mut raw = valid.encode();
        raw[6] = 9;
        assert!(matches!(FrameHeader::decode(&raw), Err(WireError::InvalidRpcKind(9))));

        // Non-zero reserved byte
        let mut raw = valid.encode();
        raw[7] = 1;
        assert!(matches!(FrameHeader::decode(&raw), Err(WireError::NonZeroReserved(1))));

        // Wrong cluster_id
        let mut bad = valid;
        bad.cluster_id = *b"wrong-cluster-id";
        assert_eq!(
            bad.validate_request(&TEST_CLUSTER, &peers, 2, &cfg),
            Err(WireError::ClusterIdMismatch)
        );

        // Unknown source_node_id
        let mut bad = valid;
        bad.source_node_id = 99;
        assert_eq!(
            bad.validate_request(&TEST_CLUSTER, &peers, 2, &cfg),
            Err(WireError::UnknownSourceNode(99))
        );

        // Wrong target_node_id
        let mut bad = valid;
        bad.target_node_id = 3;
        assert_eq!(
            bad.validate_request(&TEST_CLUSTER, &peers, 2, &cfg),
            Err(WireError::TargetNodeMismatch {
                expected: 2,
                actual: 3
            })
        );

        // Zero request_id
        let mut bad = valid;
        bad.request_id = 0;
        assert_eq!(
            bad.validate_request(&TEST_CLUSTER, &peers, 2, &cfg),
            Err(WireError::InvalidRequestId)
        );

        // Invalid group_id
        let mut bad = valid;
        bad.group_id = u64::from(LOGICAL_SHARD_COUNT) + 1;
        assert!(matches!(
            bad.validate_request(&TEST_CLUSTER, &peers, 2, &cfg),
            Err(WireError::InvalidGroupId(_))
        ));

        // Empty payload
        let mut bad = valid;
        bad.payload_len = 0;
        assert_eq!(
            bad.validate_request(&TEST_CLUSTER, &peers, 2, &cfg),
            Err(WireError::EmptyPayload)
        );

        // Oversize AppendEntries / Vote (> 4 MiB)
        let mut bad = sample_header(GroupRpcKind::AppendEntries, (DEFAULT_MAX_RPC_FRAME_BYTES + 1) as u32);
        assert!(matches!(
            bad.validate_request(&TEST_CLUSTER, &peers, 2, &cfg),
            Err(WireError::FrameTooLarge { .. })
        ));
        bad.kind = GroupRpcKind::Vote;
        assert!(matches!(
            bad.validate_request(&TEST_CLUSTER, &peers, 2, &cfg),
            Err(WireError::FrameTooLarge { .. })
        ));

        // 4 MiB + 1 is allowed for InstallSnapshot, 16 MiB + 1 is rejected.
        let snap_ok = sample_header(GroupRpcKind::InstallSnapshot, (DEFAULT_MAX_RPC_FRAME_BYTES + 1) as u32);
        assert_eq!(
            snap_ok.validate_request(&TEST_CLUSTER, &peers, 2, &cfg).unwrap(),
            DEFAULT_MAX_RPC_FRAME_BYTES + 1
        );
        let snap_over = sample_header(
            GroupRpcKind::InstallSnapshot,
            (DEFAULT_MAX_SNAPSHOT_FRAME_BYTES + 1) as u32,
        );
        assert!(matches!(
            snap_over.validate_request(&TEST_CLUSTER, &peers, 2, &cfg),
            Err(WireError::FrameTooLarge { .. })
        ));
    }

    #[tokio::test]
    async fn server_rejects_bad_headers_and_oversize_without_alloc_or_dispatch() {
        let cfg = RaftWireConfig::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mock = Arc::new(MockRaftHandler::new(Duration::ZERO, false));
        let rpc_handler = Arc::new(
            RemotePeerRaftRpcHandler::new(
                2,
                TEST_CLUSTER,
                [1],
                cfg.clone(),
                PLACEMENT_CATALOG_GROUP_ID,
            )
            .unwrap(),
        );
        rpc_handler
            .register_group(PLACEMENT_CATALOG_GROUP_ID, mock.clone())
            .unwrap();
        let server = spawn_raft_wire_server(listener, Arc::clone(&rpc_handler), cfg).unwrap();

        let bad_frames = [
            // Bad magic
            {
                let mut f = sample_header(GroupRpcKind::Vote, 16).encode();
                f[0] = b'Z';
                f
            },
            // Bad version
            {
                let mut f = sample_header(GroupRpcKind::Vote, 16).encode();
                f[4] = 99;
                f
            },
            // Wrong cluster_id
            {
                let mut h = sample_header(GroupRpcKind::Vote, 16);
                h.cluster_id = *b"other-cluster-id";
                h.encode()
            },
            // Wrong source_node_id
            {
                let mut h = sample_header(GroupRpcKind::Vote, 16);
                h.source_node_id = 7;
                h.encode()
            },
            // Wrong target_node_id
            {
                let mut h = sample_header(GroupRpcKind::Vote, 16);
                h.target_node_id = 9;
                h.encode()
            },
            // Zero request_id
            {
                let mut h = sample_header(GroupRpcKind::Vote, 16);
                h.request_id = 0;
                h.encode()
            },
            // Huge u32::MAX payload length: must reject BEFORE allocating.
            sample_header(GroupRpcKind::InstallSnapshot, u32::MAX).encode(),
        ];

        for frame in bad_frames {
            let mut stream = TcpStream::connect(addr).await.unwrap();
            stream.set_nodelay(true).unwrap();
            stream.write_all(&frame).await.unwrap();
            let mut buf = [0u8; 8];
            let n = tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(n, 0, "server must close socket immediately on invalid header");
        }

        assert_eq!(mock.calls.load(Ordering::Relaxed), 0);
        assert_eq!(rpc_handler.metrics().rejected_frames, bad_frames.len() as u64);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn loopback_multiplexed_round_trip_covers_all_rpcs_and_groups() {
        let cfg = RaftWireConfig::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let catalog_mock = Arc::new(MockRaftHandler::new(Duration::ZERO, false));
        let shard_mock = Arc::new(MockRaftHandler::new(Duration::ZERO, false));
        let rpc_handler = Arc::new(
            RemotePeerRaftRpcHandler::new(
                2,
                TEST_CLUSTER,
                [1],
                cfg.clone(),
                PLACEMENT_CATALOG_GROUP_ID,
            )
            .unwrap(),
        );
        rpc_handler
            .register_group(PLACEMENT_CATALOG_GROUP_ID, catalog_mock.clone())
            .unwrap();
        rpc_handler.register_group(1, shard_mock.clone()).unwrap();
        let server =
            spawn_raft_wire_server(listener, Arc::clone(&rpc_handler), cfg.clone()).unwrap();

        let mut transport_cfg = default_shared_peer_transport_config();
        transport_cfg.connection_pool_width = 1;
        let peers = BTreeMap::from([(1u64, "127.0.0.1:1".parse().unwrap()), (2u64, addr)]);
        let catalog_factory = TcpRaftNetworkFactory::new(
            1,
            TEST_CLUSTER,
            GroupKind::PlacementCatalog,
            peers,
            transport_cfg,
            cfg,
        )
        .unwrap();
        let mut shard_factory = catalog_factory.for_group(GroupKind::Data { shard_id: 0 });
        let mut catalog_factory_mut = catalog_factory.clone();
        let mut c_conn = catalog_factory_mut
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;
        let mut s_conn = shard_factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;
        let mut s_conn_snap = shard_factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;

        let (ae, v, snap) = tokio::join!(
            c_conn.append_entries(sample_append(), test_rpc_option()),
            s_conn.vote(
                VoteRequest {
                    vote: Vote::new(4, 1),
                    last_log_id: None,
                },
                test_rpc_option()
            ),
            s_conn_snap.install_snapshot(
                InstallSnapshotRequest {
                    vote: Vote::new(4, 1),
                    meta: openraft::SnapshotMeta {
                        last_log_id: None,
                        last_membership: openraft::StoredMembership::default(),
                        snapshot_id: "snap-1".into(),
                    },
                    offset: 0,
                    data: vec![0xAB; 2048],
                    done: true,
                },
                test_rpc_option()
            )
        );

        assert_eq!(ae.unwrap(), AppendEntriesResponse::Success);
        assert!(v.unwrap().vote_granted);
        assert_eq!(snap.unwrap().vote, Vote::new(4, 1));
        assert_eq!(catalog_mock.calls.load(Ordering::Relaxed), 1);
        assert_eq!(shard_mock.calls.load(Ordering::Relaxed), 2);
        assert_eq!(catalog_factory.pool().active_connection_count(), 1);
        let metrics = catalog_factory.transport().metrics();
        assert_eq!(metrics.admission.successes, 3);
        assert_eq!(metrics.admission.inflight_rpcs, 0);
        assert_eq!(metrics.admission.inflight_bytes, 0);
        assert_eq!(metrics.admission.snapshot_inflight_bytes, 0);

        server.shutdown().await;
    }

    #[tokio::test]
    async fn remote_raft_error_round_trips_and_handler_trait_dispatches() {
        let cfg = RaftWireConfig::default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let err_mock = Arc::new(MockRaftHandler::new(Duration::ZERO, true));
        let rpc_handler = Arc::new(
            RemotePeerRaftRpcHandler::new(
                2,
                TEST_CLUSTER,
                [1],
                cfg.clone(),
                PLACEMENT_CATALOG_GROUP_ID,
            )
            .unwrap(),
        );
        rpc_handler
            .register_group(PLACEMENT_CATALOG_GROUP_ID, err_mock.clone())
            .unwrap();
        // Verify RaftRpcHandler trait impl routes to default_group_id.
        let trait_resp = RaftRpcHandler::append_entries(rpc_handler.as_ref(), sample_append()).await;
        assert!(matches!(trait_resp, Err(RaftError::Fatal(Fatal::Stopped))));

        let server =
            spawn_raft_wire_server(listener, Arc::clone(&rpc_handler), cfg.clone()).unwrap();
        let peers = BTreeMap::from([(1u64, "127.0.0.1:1".parse().unwrap()), (2u64, addr)]);
        let mut factory = TcpRaftNetworkFactory::new(
            1,
            TEST_CLUSTER,
            GroupKind::PlacementCatalog,
            peers,
            default_shared_peer_transport_config(),
            cfg,
        )
        .unwrap();
        let mut conn = factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;

        let err = conn
            .append_entries(sample_append(), test_rpc_option())
            .await
            .unwrap_err();
        assert!(
            matches!(err, RPCError::RemoteError(_)),
            "expected RemoteError, got {err:?}"
        );
        assert_eq!(err_mock.calls.load(Ordering::Relaxed), 2);
        server.shutdown().await;
    }

    #[tokio::test]
    async fn admission_saturation_maps_to_network_and_drop_releases_permits() {
        let cfg = RaftWireConfig {
            rpc_timeout: Duration::from_millis(120),
            ..RaftWireConfig::default()
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let slow_mock = Arc::new(MockRaftHandler::new(Duration::from_millis(300), false));
        let rpc_handler = Arc::new(
            RemotePeerRaftRpcHandler::new(
                2,
                TEST_CLUSTER,
                [1],
                cfg.clone(),
                PLACEMENT_CATALOG_GROUP_ID,
            )
            .unwrap(),
        );
        rpc_handler.register_group(1, slow_mock).unwrap();
        let server =
            spawn_raft_wire_server(listener, Arc::clone(&rpc_handler), cfg.clone()).unwrap();

        let transport_cfg = SharedPeerTransportConfig {
            connection_pool_width: 1,
            global_inflight_rpcs: 1,
            global_inflight_bytes: 1024 * 1024,
            per_peer_inflight_rpcs: 1,
            per_peer_inflight_bytes: 1024 * 1024,
            per_group_inflight_rpcs: 1,
            per_group_inflight_bytes: 1024 * 1024,
            global_snapshot_inflight_bytes: 1024 * 1024,
            per_peer_snapshot_inflight_bytes: 1024 * 1024,
        };
        let peers = BTreeMap::from([(1u64, "127.0.0.1:1".parse().unwrap()), (2u64, addr)]);
        let mut factory = TcpRaftNetworkFactory::new(
            1,
            TEST_CLUSTER,
            GroupKind::Data { shard_id: 0 },
            peers,
            transport_cfg,
            cfg,
        )
        .unwrap();
        let mut conn1 = factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;
        let mut conn2 = factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;

        // First call occupies the single permit and stalls inside slow_mock.
        let handle = tokio::spawn(async move {
            conn1
                .append_entries(sample_append(), test_rpc_option())
                .await
        });

        tokio::time::timeout(Duration::from_secs(1), async {
            while factory.transport().metrics().admission.inflight_rpcs == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("in-flight RPC must acquire permit");

        // Second call hits local admission backpressure -> retryable Network (NOT Unreachable).
        let err = conn2
            .append_entries(sample_append(), test_rpc_option())
            .await
            .unwrap_err();
        assert!(
            matches!(err, RPCError::Network(_)),
            "expected retryable Network on PeerBusy, got {err:?}"
        );

        // First call times out at rpc_timeout -> releases permit cleanly.
        let first_err = handle.await.unwrap().unwrap_err();
        assert!(matches!(first_err, RPCError::Network(_)));

        let after = factory.transport().metrics();
        assert_eq!(after.admission.rejections, 1);
        assert_eq!(after.admission.failures, 1);
        assert_eq!(after.admission.inflight_rpcs, 0);
        assert_eq!(after.admission.inflight_bytes, 0);

        // Drop-cancellation releases permit and records cancellation.
        let mut conn3 = factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;
        let cancel_handle = tokio::spawn(async move {
            let _ = conn3
                .append_entries(sample_append(), test_rpc_option())
                .await;
        });
        tokio::time::timeout(Duration::from_secs(1), async {
            while factory.transport().metrics().admission.inflight_rpcs == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        cancel_handle.abort();
        let _ = cancel_handle.await;

        let cancelled = factory.transport().metrics();
        assert_eq!(cancelled.admission.cancellations, 1);
        assert_eq!(cancelled.admission.inflight_rpcs, 0);
        assert_eq!(cancelled.admission.inflight_bytes, 0);
        assert_eq!(cancelled.admission.snapshot_inflight_bytes, 0);

        server.shutdown().await;
    }

    #[test]
    fn multiprocess_config_validates_bounds() {
        let peers = BTreeMap::from([
            (1u64, "127.0.0.1:31001".parse().unwrap()),
            (2u64, "127.0.0.1:31002".parse().unwrap()),
            (3u64, "127.0.0.1:31003".parse().unwrap()),
        ]);
        let cfg = MultiProcessRaftConfig {
            local_node_id: 1,
            cluster_id: TEST_CLUSTER,
            catalog_voters: [1, 2, 3],
            peer_addrs: peers,
            data_endpoints: BTreeMap::new(),
            peer_bind: "127.0.0.1:31001".parse().unwrap(),
            data_dir: PathBuf::from("/tmp/hkv-mp-cfg-test"),
            shards: vec![0],
            drive_interval: Duration::from_millis(200),
            reconcile_interval: Duration::from_secs(1),
            max_concurrent_movements: 2,
            per_node_max_concurrent: 1,
            heartbeat_ms: 100,
            election_min_ms: 300,
            election_max_ms: 600,
            wire: RaftWireConfig::default(),
            transport: default_shared_peer_transport_config(),
            raft_peer_tls: None,
        };
        cfg.validate().unwrap();

        let mut bad = cfg.clone();
        bad.local_node_id = 99;
        assert!(bad.validate().is_err());

        let mut bad = cfg.clone();
        bad.shards.clear();
        assert!(bad.validate().is_err());

        let mut bad = cfg;
        bad.wire.max_rpc_frame_bytes = DEFAULT_MAX_RPC_FRAME_BYTES + 1;
        assert!(bad.validate().is_err());
    }

    fn der_to_pem_test(label: &str, der: &[u8]) -> String {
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
            b64.push(if i + 1 < der.len() {
                TABLE[((n >> 6) & 0x3F) as usize] as char
            } else {
                '='
            });
            b64.push(if i + 2 < der.len() {
                TABLE[(n & 0x3F) as usize] as char
            } else {
                '='
            });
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

    fn issue_test_ca(cn: &str) -> (rcgen::Issuer<'static, rcgen::KeyPair>, String) {
        use rcgen::{BasicConstraints, CertificateParams, DistinguishedName, DnType, IsCa, KeyPair, KeyUsagePurpose};
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, cn);
        params.distinguished_name = dn;
        let key = KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        (rcgen::Issuer::new(params, key), der_to_pem_test("CERTIFICATE", cert.der().as_ref()))
    }

    fn issue_peer_cert(
        issuer: &rcgen::Issuer<'static, rcgen::KeyPair>,
        cn: &str,
    ) -> (String, String) {
        use rcgen::{
            CertificateParams, DistinguishedName, DnType, ExtendedKeyUsagePurpose, KeyPair,
            KeyUsagePurpose, SanType,
        };
        let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        params
            .subject_alt_names
            .push(SanType::IpAddress("127.0.0.1".parse().unwrap()));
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
        let key = KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, issuer).unwrap();
        (
            der_to_pem_test("CERTIFICATE", cert.der().as_ref()),
            der_to_pem_test("PRIVATE KEY", &key.serialize_der()),
        )
    }

    #[tokio::test]
    async fn mtls_loopback_rpc_succeeds_and_rejects_untrusted_or_missing_client_cert() {
        use crate::security::{TlsClientConfig, TlsServerConfig};
        use std::fs;

        let dir = std::env::temp_dir().join(format!("hkv-raft-wire-mtls-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(dir.clone());

        let (ca1, ca1_pem) = issue_test_ca("raft-ca-1");
        let (ca2, _ca2_pem) = issue_test_ca("raft-ca-2");
        let (srv_cert, srv_key) = issue_peer_cert(&ca1, "raft-node-2");
        let (cli_cert, cli_key) = issue_peer_cert(&ca1, "raft-node-1");
        let (bad_cert, bad_key) = issue_peer_cert(&ca2, "raft-rogue");

        let ca1_path = dir.join("ca1.pem");
        let srv_cert_path = dir.join("srv.pem");
        let srv_key_path = dir.join("srv.key");
        let cli_cert_path = dir.join("cli.pem");
        let cli_key_path = dir.join("cli.key");
        let bad_cert_path = dir.join("bad.pem");
        let bad_key_path = dir.join("bad.key");
        fs::write(&ca1_path, &ca1_pem).unwrap();
        fs::write(&srv_cert_path, &srv_cert).unwrap();
        fs::write(&srv_key_path, &srv_key).unwrap();
        fs::write(&cli_cert_path, &cli_cert).unwrap();
        fs::write(&cli_key_path, &cli_key).unwrap();
        fs::write(&bad_cert_path, &bad_cert).unwrap();
        fs::write(&bad_key_path, &bad_key).unwrap();

        let srv_acceptor = Arc::new(
            TlsServerAcceptor::from_config(
                &TlsServerConfig::new(
                    srv_cert_path.clone(),
                    srv_key_path.clone(),
                    Some(ca1_path.clone()),
                    TlsClientAuthMode::Require,
                    5_000,
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let good_connector = Arc::new(
            TlsClientConnector::from_config(
                &TlsClientConfig::new(
                    Some(ca1_path.clone()),
                    Some(cli_cert_path),
                    Some(cli_key_path),
                    None,
                    5_000,
                )
                .unwrap(),
            )
            .unwrap(),
        );
        let no_cert_connector = Arc::new(
            TlsClientConnector::from_config(
                &TlsClientConfig::new(Some(ca1_path.clone()), None, None, None, 5_000).unwrap(),
            )
            .unwrap(),
        );
        let untrusted_connector = Arc::new(
            TlsClientConnector::from_config(
                &TlsClientConfig::new(
                    Some(ca1_path.clone()),
                    Some(bad_cert_path),
                    Some(bad_key_path),
                    None,
                    5_000,
                )
                .unwrap(),
            )
            .unwrap(),
        );

        // Non-Require server acceptor must fail closed in RaftWireTlsConfig::validate().
        let opt_acceptor = Arc::new(
            TlsServerAcceptor::from_config(
                &TlsServerConfig::new(
                    srv_cert_path,
                    srv_key_path,
                    Some(ca1_path),
                    TlsClientAuthMode::Optional,
                    5_000,
                )
                .unwrap(),
            )
            .unwrap(),
        );
        assert!(RaftWireTlsConfig::new(
            opt_acceptor,
            good_connector.clone(),
            Duration::from_secs(5),
            BTreeMap::new(),
        )
        .is_err());

        let tls_cfg = RaftWireTlsConfig::new(
            srv_acceptor.clone(),
            good_connector.clone(),
            Duration::from_secs(5),
            BTreeMap::new(),
        )
        .unwrap();
        let cfg = RaftWireConfig::default();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mock = Arc::new(MockRaftHandler::new(Duration::ZERO, false));
        let rpc_handler = Arc::new(
            RemotePeerRaftRpcHandler::new(
                2,
                TEST_CLUSTER,
                [1],
                cfg,
                PLACEMENT_CATALOG_GROUP_ID,
            )
            .unwrap(),
        );
        rpc_handler
            .register_group(PLACEMENT_CATALOG_GROUP_ID, mock.clone())
            .unwrap();
        rpc_handler.register_group(1, mock.clone()).unwrap();
        let server = spawn_raft_wire_server_with_tls(
            listener,
            Arc::clone(&rpc_handler),
            cfg,
            Some(tls_cfg.clone()),
        )
        .unwrap();

        // 1. Valid mTLS peer succeeds across all 3 RPC kinds.
        let peers = BTreeMap::from([(1u64, "127.0.0.1:1".parse().unwrap()), (2u64, addr)]);
        let mut factory = TcpRaftNetworkFactory::new_with_tls(
            1,
            TEST_CLUSTER,
            GroupKind::Data { shard_id: 0 },
            peers.clone(),
            default_shared_peer_transport_config(),
            cfg,
            Some(tls_cfg),
        )
        .unwrap();
        let mut conn = factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;
        assert_eq!(
            conn.append_entries(sample_append(), test_rpc_option())
                .await
                .unwrap(),
            AppendEntriesResponse::Success
        );
        assert!(
            conn.vote(
                VoteRequest {
                    vote: Vote::new(2, 1),
                    last_log_id: None,
                },
                test_rpc_option(),
            )
            .await
            .unwrap()
            .vote_granted
        );
        assert_eq!(
            conn.install_snapshot(
                InstallSnapshotRequest {
                    vote: Vote::new(2, 1),
                    meta: openraft::SnapshotMeta {
                        last_log_id: None,
                        last_membership: openraft::StoredMembership::default(),
                        snapshot_id: "mtls-snap".into(),
                    },
                    offset: 0,
                    data: vec![0xCD; 1024],
                    done: true,
                },
                test_rpc_option(),
            )
            .await
            .unwrap()
            .vote,
            Vote::new(2, 1)
        );
        assert_eq!(mock.calls.load(Ordering::Relaxed), 3);

        // 2. Plaintext HKRW peer fails closed before header validation or dispatch.
        let plain_cfg = RaftWireConfig::default();
        let mut plain_factory = TcpRaftNetworkFactory::new(
            1,
            TEST_CLUSTER,
            GroupKind::Data { shard_id: 0 },
            peers.clone(),
            default_shared_peer_transport_config(),
            plain_cfg,
        )
        .unwrap();
        let mut plain_conn = plain_factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;
        assert!(plain_conn
            .append_entries(sample_append(), test_rpc_option())
            .await
            .is_err());

        // 3. Missing client cert fails closed before header validation or dispatch.
        let no_cert_tls = RaftWireTlsConfig::new(
            srv_acceptor.clone(),
            no_cert_connector,
            Duration::from_secs(5),
            BTreeMap::new(),
        )
        .unwrap();
        let mut no_cert_factory = TcpRaftNetworkFactory::new_with_tls(
            1,
            TEST_CLUSTER,
            GroupKind::Data { shard_id: 0 },
            peers.clone(),
            default_shared_peer_transport_config(),
            RaftWireConfig::default(),
            Some(no_cert_tls),
        )
        .unwrap();
        let mut no_cert_conn = no_cert_factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;
        assert!(no_cert_conn
            .append_entries(sample_append(), test_rpc_option())
            .await
            .is_err());

        // 4. Untrusted CA client cert fails closed before header validation or dispatch.
        let untrusted_tls = RaftWireTlsConfig::new(
            srv_acceptor,
            untrusted_connector,
            Duration::from_secs(5),
            BTreeMap::new(),
        )
        .unwrap();
        let mut untrusted_factory = TcpRaftNetworkFactory::new_with_tls(
            1,
            TEST_CLUSTER,
            GroupKind::Data { shard_id: 0 },
            peers,
            default_shared_peer_transport_config(),
            RaftWireConfig::default(),
            Some(untrusted_tls),
        )
        .unwrap();
        let mut untrusted_conn = untrusted_factory
            .new_client(2, &RaftNode::new(addr.to_string()))
            .await;
        assert!(untrusted_conn
            .append_entries(sample_append(), test_rpc_option())
            .await
            .is_err());

        assert_eq!(mock.calls.load(Ordering::Relaxed), 3);
        assert_eq!(rpc_handler.metrics().rejected_frames, 0);
        server.shutdown().await;
    }
}
