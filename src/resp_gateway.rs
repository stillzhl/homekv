//! SIMD-accelerated multi-core pipelined RESP2/RESP3 TCP gateway (Spec 0015).
//!
//! Uses `memchr` SIMD `\r\n` boundary scanning, `itoa` zero-allocation integer
//! formatting, reusable 64 KiB read/write buffers per connection, and
//! `TCP_NODELAY = true` across `direct`, `proxy`, and `cluster` modes.

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use itoa::Buffer as ItoaBuffer;
use memchr::memchr;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinHandle;

use crate::client::{ClientError, HomeKvClient};
use crate::cluster::{RouteDecision, RouteRedirect, ShardRouteJudge};
use crate::data_model::{
    Clock, DataCommand, DataError, DataResponse, DataValue, DeleteCondition, ScoreBound,
    SetCondition, SystemClock, TotalF64, TtlSpec, ValueType, ZAddOptions,
};
use crate::data_plane::{
    RequestPayloadV2, RequestV2, ResponsePayloadV2, Status, TopologyNodeInfo, TopologyShardInfo,
    TopologySnapshot,
};
use crate::data_plane_runtime::RequestHandlerV2;
use crate::security::{
    set_tcp_nodelay, AuthConfig, PrincipalRole, TlsServerAcceptor, DEFAULT_MAX_CONCURRENT_HANDSHAKES,
};
use crate::storage::{shard_for_key, ShardStore, LOGICAL_SHARD_COUNT};

/// Reusable per-connection read/write buffer target size (64 KiB).
pub const RESP_IO_BUFFER_BYTES: usize = 64 * 1024;
/// Maximum permitted arguments in a single RESP command.
pub const MAX_RESP_ARGS: usize = 10_000;
/// Maximum permitted bulk-string payload size in bytes (8 MiB).
pub const MAX_RESP_BULK_BYTES: usize = 8 * 1024 * 1024;
/// Maximum permitted RESP header/status line length in bytes (64 KiB).
pub const MAX_RESP_LINE_BYTES: usize = 64 * 1024;
/// Maximum permitted inline command line length in bytes (64 KiB).
pub const MAX_RESP_INLINE_BYTES: usize = 64 * 1024;
/// Maximum buffered unread bytes per connection before closing fail-closed (16 MiB).
pub const MAX_RESP_BUFFER_BYTES: usize = 16 * 1024 * 1024;
/// Default cap on concurrent RESP connections.
pub const DEFAULT_MAX_RESP_CONNECTIONS: usize = 1024;
/// Total Redis-compatible hash slots.
pub const REDIS_CLUSTER_SLOTS: u16 = 16_384;

const SERVER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// Operating mode of the RESP2/RESP3 gateway.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RespMode {
    /// Direct in-process binding (single-node `ShardStore` or `RequestHandlerV2`).
    #[default]
    Direct,
    /// Forwards commands via `HomeKvClient`.
    Proxy,
    /// Cluster-aware routing emitting `-MOVED` and `-CROSSSLOT` errors.
    Cluster,
}

impl RespMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Proxy => "proxy",
            Self::Cluster => "cluster",
        }
    }
}

/// Negotiated RESP wire protocol version.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum RespProto {
    #[default]
    Resp2,
    Resp3,
}

/// Backend bound to a [`RespGatewayConfig`].
#[derive(Clone)]
pub enum RespBackend {
    /// Direct in-process single-node `ShardStore`.
    Store {
        store: ShardStore,
        clock: Arc<dyn Clock>,
        local_endpoint: String,
    },
    /// Direct in-process `RequestHandlerV2` (`Single`, `Actor`, or `Raft`).
    Handler {
        handler: Arc<dyn RequestHandlerV2>,
        route_judge: Option<Arc<dyn ShardRouteJudge>>,
        topology: Option<TopologySnapshot>,
        local_node_id: Option<u64>,
        local_endpoint: String,
    },
    /// Remote `HomeKvClient` proxy backend.
    Client {
        client: Arc<HomeKvClient>,
        local_endpoint: String,
    },
}

impl RespBackend {
    pub fn from_store(store: ShardStore, local_endpoint: impl Into<String>) -> Self {
        Self::Store {
            store,
            clock: Arc::new(SystemClock),
            local_endpoint: local_endpoint.into(),
        }
    }

    pub fn from_handler(
        handler: Arc<dyn RequestHandlerV2>,
        local_endpoint: impl Into<String>,
    ) -> Self {
        Self::Handler {
            handler,
            route_judge: None,
            topology: None,
            local_node_id: None,
            local_endpoint: local_endpoint.into(),
        }
    }

    pub fn with_route_judge(mut self, judge: Arc<dyn ShardRouteJudge>) -> Self {
        if let Self::Handler { route_judge, .. } = &mut self {
            *route_judge = Some(judge);
        }
        self
    }

    pub fn with_topology(mut self, snapshot: TopologySnapshot) -> Self {
        if let Self::Handler { topology, .. } = &mut self {
            *topology = Some(snapshot);
        }
        self
    }

    pub fn with_local_node_id(mut self, node_id: u64) -> Self {
        if let Self::Handler { local_node_id, .. } = &mut self {
            *local_node_id = Some(node_id);
        }
        self
    }

    pub fn from_client(client: Arc<HomeKvClient>, local_endpoint: impl Into<String>) -> Self {
        Self::Client {
            client,
            local_endpoint: local_endpoint.into(),
        }
    }

    fn local_endpoint(&self) -> &str {
        match self {
            Self::Store { local_endpoint, .. }
            | Self::Handler { local_endpoint, .. }
            | Self::Client { local_endpoint, .. } => local_endpoint.as_str(),
        }
    }
}

/// Configuration for the RESP2/RESP3 TCP gateway server.
#[derive(Clone)]
pub struct RespGatewayConfig {
    pub mode: RespMode,
    pub tls_acceptor: Option<Arc<TlsServerAcceptor>>,
    pub auth_config: Option<Arc<AuthConfig>>,
    pub require_auth: bool,
    pub max_connections: usize,
    pub max_args: usize,
    pub max_bulk_bytes: usize,
    pub max_inline_bytes: usize,
}

impl Default for RespGatewayConfig {
    fn default() -> Self {
        Self {
            mode: RespMode::Direct,
            tls_acceptor: None,
            auth_config: None,
            require_auth: false,
            max_connections: DEFAULT_MAX_RESP_CONNECTIONS,
            max_args: MAX_RESP_ARGS,
            max_bulk_bytes: MAX_RESP_BULK_BYTES,
            max_inline_bytes: MAX_RESP_INLINE_BYTES,
        }
    }
}

/// Running handle for a spawned RESP2/RESP3 gateway listener.
pub struct RespGatewayHandle {
    local_addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl RespGatewayHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.task.await;
    }
}

/// Spawns the multi-core pipelined RESP2/RESP3 TCP listener on `listener`.
pub fn spawn_resp_gateway(
    listener: TcpListener,
    backend: RespBackend,
    config: RespGatewayConfig,
) -> io::Result<RespGatewayHandle> {
    let local_addr = listener.local_addr()?;
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let max_conns = config.max_connections.max(1);
    let conn_sem = Arc::new(Semaphore::new(max_conns));
    let handshake_sem = Arc::new(Semaphore::new(DEFAULT_MAX_CONCURRENT_HANDSHAKES));
    let req_seq = Arc::new(AtomicU64::new(1));
    let config = Arc::new(config);

    let task = tokio::spawn(async move {
        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    let (tcp, _peer) = match accepted {
                        Ok(pair) => pair,
                        Err(err) => {
                            log::warn!("resp gateway accept error: {err}");
                            tokio::time::sleep(Duration::from_millis(10)).await;
                            continue;
                        }
                    };
                    if let Err(err) = set_tcp_nodelay(&tcp) {
                        log::debug!("resp gateway set_nodelay failed: {}", err.kind());
                        continue;
                    }
                    let Ok(conn_permit) = conn_sem.clone().try_acquire_owned() else {
                        drop(tcp);
                        continue;
                    };
                    let conn_backend = backend.clone();
                    let conn_cfg = Arc::clone(&config);
                    let conn_seq = Arc::clone(&req_seq);
                    let conn_hs_sem = Arc::clone(&handshake_sem);

                    tokio::spawn(async move {
                        if let Some(acceptor) = conn_cfg.tls_acceptor.clone() {
                            let Ok(hs_permit) = conn_hs_sem.try_acquire_owned() else {
                                drop(conn_permit);
                                return;
                            };
                            let (tls_stream, peer_id) = match acceptor.accept_tcp(tcp).await {
                                Ok(pair) => pair,
                                Err(err) => {
                                    drop(hs_permit);
                                    drop(conn_permit);
                                    log::debug!("resp gateway TLS handshake rejected: {err}");
                                    return;
                                }
                            };
                            drop(hs_permit);
                            let peer_role = match (&conn_cfg.auth_config, &peer_id) {
                                (Some(auth), Some(id)) if conn_cfg.require_auth => {
                                    match auth.try_authenticate_peer_identity(id) {
                                        Ok(role) => role,
                                        Err(_) => {
                                            drop(conn_permit);
                                            return;
                                        }
                                    }
                                }
                                _ => None,
                            };
                            let _ = serve_resp_stream(
                                tls_stream,
                                conn_backend,
                                conn_cfg,
                                peer_role,
                                conn_seq,
                            )
                            .await;
                        } else {
                            let _ = serve_resp_stream(
                                tcp,
                                conn_backend,
                                conn_cfg,
                                None,
                                conn_seq,
                            )
                            .await;
                        }
                        drop(conn_permit);
                    });
                }
            }
        }
    });

    Ok(RespGatewayHandle {
        local_addr,
        shutdown_tx,
        task,
    })
}

/// Serves RESP2/RESP3 commands over any `AsyncRead + AsyncWrite` stream with
/// `memchr` SIMD `\r\n` framing, `itoa` formatting, and 64 KiB pipelining.
pub async fn serve_resp_stream<S>(
    mut stream: S,
    backend: RespBackend,
    config: Arc<RespGatewayConfig>,
    initial_peer_role: Option<PrincipalRole>,
    req_seq: Arc<AtomicU64>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut read_buf = vec![0u8; RESP_IO_BUFFER_BYTES];
    let mut read_pos = 0usize;
    let mut read_end = 0usize;
    let mut write_buf = Vec::with_capacity(RESP_IO_BUFFER_BYTES);
    let mut val_scratch = Vec::with_capacity(256);
    let mut session = SessionState {
        proto: RespProto::Resp2,
        role: initial_peer_role,
        auth_attempted_failed: false,
        quit: false,
    };
    let mut itoa_buf = ItoaBuffer::new();

    loop {
        if read_end == read_buf.len() {
            if read_pos > 0 {
                read_buf.copy_within(read_pos..read_end, 0);
                read_end -= read_pos;
                read_pos = 0;
            } else if read_buf.len() >= MAX_RESP_BUFFER_BYTES {
                write_error(
                    &mut write_buf,
                    "ERR Protocol error: buffered request exceeds maximum limit",
                );
                let _ = stream.write_all(&write_buf).await;
                let _ = stream.flush().await;
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "resp read buffer cap exceeded",
                ));
            } else {
                let next = (read_buf.len() * 2).min(MAX_RESP_BUFFER_BYTES);
                read_buf.resize(next, 0);
            }
        }
        let n = stream.read(&mut read_buf[read_end..]).await?;
        if n == 0 {
            break;
        }
        read_end += n;

        let mut protocol_error: Option<&'static str> = None;
        let mut handler_fast_reads = 0u64;

        while read_pos < read_end {
            // Zero-alloc inline fast path for unauthenticated plain GET / SET.
            if !config.require_auth {
                match &backend {
                    RespBackend::Store { store, .. } => {
                        if let Some((key, consumed)) =
                            try_parse_fast_get(&read_buf[read_pos..read_end], &config)
                        {
                            val_scratch.clear();
                            if let Some(res) = store.get_fast_v2_bytes_into(key, &mut val_scratch) {
                                read_pos += consumed;
                                match res {
                                    Ok(true) => write_bulk(&mut write_buf, &val_scratch, &mut itoa_buf),
                                    Ok(false) => write_null(&mut write_buf, session.proto),
                                    Err(err) => {
                                        write_error(&mut write_buf, &format!("ERR storage error: {err:?}"));
                                    }
                                }
                                continue;
                            }
                        }
                    }
                    RespBackend::Handler {
                        handler,
                        route_judge,
                        topology,
                        local_node_id,
                        ..
                    } => {
                        if let Some((key, consumed)) =
                            try_parse_fast_get(&read_buf[read_pos..read_end], &config)
                        {
                            let shard_id = shard_for_key(key).as_u16();
                            let cluster_ok = if config.mode != RespMode::Cluster {
                                true
                            } else if route_judge.is_some() {
                                false
                            } else {
                                static_cluster_is_local(shard_id, topology.as_ref(), *local_node_id)
                            };
                            if cluster_ok {
                                val_scratch.clear();
                                if let Some(res) = handler.try_handle_v2_get_into_batched(
                                    shard_id,
                                    key,
                                    &mut val_scratch,
                                ) {
                                    read_pos += consumed;
                                    match res {
                                        Ok(true) => {
                                            handler_fast_reads += 1;
                                            write_bulk(&mut write_buf, &val_scratch, &mut itoa_buf);
                                        }
                                        Ok(false) => {
                                            handler_fast_reads += 1;
                                            write_null(&mut write_buf, session.proto);
                                        }
                                        Err(status) => {
                                            write_error(
                                                &mut write_buf,
                                                &format!("ERR backend status: {status:?}"),
                                            );
                                        }
                                    }
                                    continue;
                                }
                            }
                        } else if let Some((key, value, consumed)) =
                            try_parse_fast_set(&read_buf[read_pos..read_end], &config)
                        {
                            let shard_id = shard_for_key(key).as_u16();
                            let cluster_ok = if config.mode != RespMode::Cluster {
                                true
                            } else if route_judge.is_some() {
                                false
                            } else {
                                static_cluster_is_local(shard_id, topology.as_ref(), *local_node_id)
                            };
                            if cluster_ok {
                                if let Some(res) =
                                    handler.try_handle_v2_set_fast(shard_id, key, value)
                                {
                                    read_pos += consumed;
                                    match res {
                                        Ok(_) => write_buf.extend_from_slice(b"+OK\r\n"),
                                        Err(status) => {
                                            write_error(
                                                &mut write_buf,
                                                &format!("ERR backend status: {status:?}"),
                                            );
                                        }
                                    }
                                    continue;
                                }
                            }
                        }
                    }
                    RespBackend::Client { .. } => {}
                }
            }
            match parse_command(&read_buf[read_pos..read_end], &config) {
                ParseResult::Incomplete => break,
                ParseResult::Error(msg) => {
                    protocol_error = Some(msg);
                    break;
                }
                ParseResult::Complete { args, consumed } => {
                    read_pos += consumed;
                    if args.is_empty() {
                        continue;
                    }
                    dispatch_command(
                        &args,
                        &backend,
                        &config,
                        &mut session,
                        &req_seq,
                        &mut write_buf,
                        &mut itoa_buf,
                    )
                    .await;
                    if session.quit {
                        break;
                    }
                }
            }
        }
        if handler_fast_reads > 0 {
            if let RespBackend::Handler { handler, .. } = &backend {
                handler.flush_fast_get_metrics(handler_fast_reads);
            }
        }

        if let Some(err_msg) = protocol_error {
            write_error(&mut write_buf, err_msg);
            stream.write_all(&write_buf).await?;
            stream.flush().await?;
            return Err(io::Error::new(io::ErrorKind::InvalidData, err_msg));
        }

        if !write_buf.is_empty() {
            stream.write_all(&write_buf).await?;
            stream.flush().await?;
            write_buf.clear();
            if write_buf.capacity() > RESP_IO_BUFFER_BYTES * 8 {
                write_buf.shrink_to(RESP_IO_BUFFER_BYTES);
            }
        }

        if session.quit {
            let _ = stream.shutdown().await;
            break;
        }

        if read_pos == read_end {
            read_pos = 0;
            read_end = 0;
            if read_buf.len() > RESP_IO_BUFFER_BYTES * 8 {
                read_buf.truncate(RESP_IO_BUFFER_BYTES);
                read_buf.shrink_to_fit();
            }
        } else if read_pos >= read_buf.len() / 2 {
            read_buf.copy_within(read_pos..read_end, 0);
            read_end -= read_pos;
            read_pos = 0;
        }
    }
    Ok(())
}

/// Zero-alloc fast parser for `*2\r\n$3\r\nGET\r\n$<len>\r\n<key>\r\n`.
#[inline]
fn try_parse_fast_get<'a>(buf: &'a [u8], cfg: &RespGatewayConfig) -> Option<(&'a [u8], usize)> {
    const PREFIX: &[u8] = b"*2\r\n$3\r\nGET\r\n$";
    if buf.len() < PREFIX.len() + 5 {
        return None;
    }
    if !buf.starts_with(PREFIX) {
        // Also support lowercase `get`
        if !buf.starts_with(b"*2\r\n$3\r\nget\r\n$") {
            return None;
        }
    }
    let rest = &buf[PREFIX.len()..];
    let len_end = find_crlf(rest)?;
    if len_end > 16 {
        return None;
    }
    let klen = parse_non_negative_usize(&rest[..len_end])?;
    if klen > cfg.max_bulk_bytes {
        return None;
    }
    let key_start = PREFIX.len() + len_end + 2;
    let key_end = key_start.checked_add(klen)?;
    let frame_end = key_end.checked_add(2)?;
    if buf.len() < frame_end || buf[key_end] != b'\r' || buf[key_end + 1] != b'\n' {
        return None;
    }
    Some((&buf[key_start..key_end], frame_end))
}

#[inline]
fn try_parse_fast_set<'a>(
    buf: &'a [u8],
    cfg: &RespGatewayConfig,
) -> Option<(&'a [u8], &'a [u8], usize)> {
    const PREFIX: &[u8] = b"*3\r\n$3\r\nSET\r\n$";
    if buf.len() < PREFIX.len() + 9 {
        return None;
    }
    if !buf.starts_with(PREFIX) && !buf.starts_with(b"*3\r\n$3\r\nset\r\n$") {
        return None;
    }
    let rest = &buf[PREFIX.len()..];
    let klen_end = find_crlf(rest)?;
    if klen_end > 16 {
        return None;
    }
    let klen = parse_non_negative_usize(&rest[..klen_end])?;
    if klen == 0 || klen > cfg.max_bulk_bytes {
        return None;
    }
    let key_start = PREFIX.len() + klen_end + 2;
    let key_end = key_start.checked_add(klen)?;
    if buf.len() < key_end + 4 || buf[key_end] != b'\r' || buf[key_end + 1] != b'\n' || buf[key_end + 2] != b'$' {
        return None;
    }
    let vrest = &buf[key_end + 3..];
    let vlen_end = find_crlf(vrest)?;
    if vlen_end > 16 {
        return None;
    }
    let vlen = parse_non_negative_usize(&vrest[..vlen_end])?;
    if vlen > cfg.max_bulk_bytes {
        return None;
    }
    let val_start = key_end + 3 + vlen_end + 2;
    let val_end = val_start.checked_add(vlen)?;
    let frame_end = val_end.checked_add(2)?;
    if buf.len() < frame_end || buf[val_end] != b'\r' || buf[val_end + 1] != b'\n' {
        return None;
    }
    Some((&buf[key_start..key_end], &buf[val_start..val_end], frame_end))
}

#[inline]
fn static_cluster_is_local(
    shard_id: u16,
    topology: Option<&TopologySnapshot>,
    local_node_id: Option<u64>,
) -> bool {
    let (Some(topo), Some(local_id)) = (topology, local_node_id) else {
        return true;
    };
    let shard = topo
        .shards
        .get(shard_id as usize)
        .filter(|s| s.shard_id == shard_id)
        .or_else(|| topo.shards.iter().find(|s| s.shard_id == shard_id));
    match shard {
        Some(s) => s.leader_hint.unwrap_or(s.desired_leader) == local_id,
        None => true,
    }
}

struct SessionState {
    proto: RespProto,
    role: Option<PrincipalRole>,
    auth_attempted_failed: bool,
    quit: bool,
}

enum ParseResult<'a> {
    Incomplete,
    Complete { args: Vec<&'a [u8]>, consumed: usize },
    Error(&'static str),
}

/// SIMD `\r\n` search using `memchr`. Returns index of `\r` (so line is `buf[..idx]` and total consumed is `idx + 2`).
#[inline]
fn find_crlf(buf: &[u8]) -> Option<usize> {
    let mut offset = 0usize;
    while offset < buf.len() {
        let rel = memchr(b'\r', &buf[offset..])?;
        let pos = offset + rel;
        if pos + 1 >= buf.len() {
            return None;
        }
        if buf[pos + 1] == b'\n' {
            return Some(pos);
        }
        offset = pos + 1;
    }
    None
}

fn parse_command<'a>(buf: &'a [u8], cfg: &RespGatewayConfig) -> ParseResult<'a> {
    if buf.is_empty() {
        return ParseResult::Incomplete;
    }
    if buf[0] == b'*' {
        parse_multibulk(buf, cfg)
    } else {
        parse_inline(buf, cfg)
    }
}

fn parse_multibulk<'a>(buf: &'a [u8], cfg: &RespGatewayConfig) -> ParseResult<'a> {
    let Some(first_end) = find_crlf(buf) else {
        if buf.len() > MAX_RESP_LINE_BYTES {
            return ParseResult::Error("ERR Protocol error: too big multibulk header line");
        }
        return ParseResult::Incomplete;
    };
    if first_end > MAX_RESP_LINE_BYTES {
        return ParseResult::Error("ERR Protocol error: too big multibulk header line");
    }
    let count_raw = &buf[1..first_end];
    let Some(count) = parse_non_negative_usize(count_raw) else {
        return ParseResult::Error("ERR Protocol error: invalid multibulk length");
    };
    if count > cfg.max_args {
        return ParseResult::Error("ERR Protocol error: too many arguments");
    }

    let mut pos = first_end + 2;
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        if pos >= buf.len() {
            return ParseResult::Incomplete;
        }
        if buf[pos] != b'$' {
            return ParseResult::Error("ERR Protocol error: expected '$'");
        }
        let Some(len_rel) = find_crlf(&buf[pos..]) else {
            if buf.len() - pos > MAX_RESP_LINE_BYTES {
                return ParseResult::Error("ERR Protocol error: too big bulk length line");
            }
            return ParseResult::Incomplete;
        };
        if len_rel > MAX_RESP_LINE_BYTES {
            return ParseResult::Error("ERR Protocol error: too big bulk length line");
        }
        let len_raw = &buf[pos + 1..pos + len_rel];
        let Some(bulk_len) = parse_non_negative_usize(len_raw) else {
            return ParseResult::Error("ERR Protocol error: invalid bulk length");
        };
        if bulk_len > cfg.max_bulk_bytes {
            return ParseResult::Error("ERR Protocol error: invalid bulk length");
        }
        let data_start = pos + len_rel + 2;
        let data_end = match data_start.checked_add(bulk_len) {
            Some(end) => end,
            None => return ParseResult::Error("ERR Protocol error: bulk length overflow"),
        };
        let frame_end = match data_end.checked_add(2) {
            Some(end) => end,
            None => return ParseResult::Error("ERR Protocol error: bulk length overflow"),
        };
        if buf.len() < frame_end {
            return ParseResult::Incomplete;
        }
        if buf[data_end] != b'\r' || buf[data_end + 1] != b'\n' {
            return ParseResult::Error("ERR Protocol error: missing CRLF after bulk payload");
        }
        args.push(&buf[data_start..data_end]);
        pos = frame_end;
    }

    ParseResult::Complete {
        args,
        consumed: pos,
    }
}

fn parse_inline<'a>(buf: &'a [u8], cfg: &RespGatewayConfig) -> ParseResult<'a> {
    let Some(end) = find_crlf(buf) else {
        if buf.len() > cfg.max_inline_bytes {
            return ParseResult::Error("ERR Protocol error: too big inline request");
        }
        return ParseResult::Incomplete;
    };
    if end > cfg.max_inline_bytes {
        return ParseResult::Error("ERR Protocol error: too big inline request");
    }
    let line = &buf[..end];
    let mut args = Vec::new();
    let mut i = 0usize;
    while i < line.len() {
        while i < line.len() && (line[i] == b' ' || line[i] == b'\t') {
            i += 1;
        }
        if i >= line.len() {
            break;
        }
        let start = i;
        while i < line.len() && line[i] != b' ' && line[i] != b'\t' {
            i += 1;
        }
        args.push(&line[start..i]);
        if args.len() > cfg.max_args {
            return ParseResult::Error("ERR Protocol error: too many inline arguments");
        }
    }
    ParseResult::Complete {
        args,
        consumed: end + 2,
    }
}

#[inline]
fn parse_non_negative_usize(bytes: &[u8]) -> Option<usize> {
    if bytes.is_empty() {
        return None;
    }
    let mut val = 0usize;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return None;
        }
        val = val.checked_mul(10)?.checked_add((b - b'0') as usize)?;
    }
    Some(val)
}

#[inline]
fn parse_i64(bytes: &[u8]) -> Result<i64, ()> {
    std::str::from_utf8(bytes)
        .map_err(|_| ())?
        .parse::<i64>()
        .map_err(|_| ())
}

#[inline]
fn parse_f64(bytes: &[u8]) -> Result<f64, ()> {
    let val = std::str::from_utf8(bytes)
        .map_err(|_| ())?
        .parse::<f64>()
        .map_err(|_| ())?;
    if !val.is_finite() {
        return Err(());
    }
    Ok(val)
}

/// Computes Redis Cluster CRC16-CCITT (XMODEM) hash slot with `{tag}` support.
pub fn crc16_slot(key: &[u8]) -> u16 {
    let slice = match memchr(b'{', key) {
        Some(start) => match memchr(b'}', &key[start + 1..]) {
            Some(rel_end) if rel_end > 0 => &key[start + 1..start + 1 + rel_end],
            _ => key,
        },
        None => key,
    };
    let mut crc = 0u16;
    for &byte in slice {
        crc ^= (byte as u16) << 8;
        for _ in 0..8 {
            if crc & 0x8000 != 0 {
                crc = (crc << 1) ^ 0x1021;
            } else {
                crc <<= 1;
            }
        }
    }
    crc % REDIS_CLUSTER_SLOTS
}

fn eq_ascii_icase(a: &[u8], b: &[u8]) -> bool {
    a.eq_ignore_ascii_case(b)
}

fn to_upper_cmd<'a>(raw: &[u8], buf: &'a mut [u8; 32]) -> &'a [u8] {
    if raw.len() > buf.len() {
        return b"";
    }
    for (dst, &src) in buf.iter_mut().zip(raw.iter()) {
        *dst = src.to_ascii_uppercase();
    }
    &buf[..raw.len()]
}

// ---------- Wire Encoders (RESP2 & RESP3 with `itoa`) ----------

#[inline]
fn write_simple_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'+');
    out.extend_from_slice(s.as_bytes());
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn write_ok(out: &mut Vec<u8>) {
    out.extend_from_slice(b"+OK\r\n");
}

#[inline]
fn write_error(out: &mut Vec<u8>, msg: &str) {
    out.push(b'-');
    for &b in msg.as_bytes() {
        if b == b'\r' || b == b'\n' {
            out.push(b' ');
        } else {
            out.push(b);
        }
    }
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn write_int(out: &mut Vec<u8>, n: i64, itoa_buf: &mut ItoaBuffer) {
    out.push(b':');
    out.extend_from_slice(itoa_buf.format(n).as_bytes());
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn write_uint(out: &mut Vec<u8>, n: u64, itoa_buf: &mut ItoaBuffer) {
    out.push(b':');
    out.extend_from_slice(itoa_buf.format(n).as_bytes());
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn write_bulk(out: &mut Vec<u8>, data: &[u8], itoa_buf: &mut ItoaBuffer) {
    out.push(b'$');
    out.extend_from_slice(itoa_buf.format(data.len()).as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn write_null(out: &mut Vec<u8>, proto: RespProto) {
    match proto {
        RespProto::Resp2 => out.extend_from_slice(b"$-1\r\n"),
        RespProto::Resp3 => out.extend_from_slice(b"_\r\n"),
    }
}

#[inline]
fn write_bool_resp3(out: &mut Vec<u8>, val: bool, proto: RespProto) {
    match proto {
        RespProto::Resp2 => out.extend_from_slice(if val { b":1\r\n" } else { b":0\r\n" }),
        RespProto::Resp3 => out.extend_from_slice(if val { b"#t\r\n" } else { b"#f\r\n" }),
    }
}

#[inline]
fn write_double(out: &mut Vec<u8>, val: f64, proto: RespProto, itoa_buf: &mut ItoaBuffer) {
    let s = format_score(val);
    match proto {
        RespProto::Resp2 => write_bulk(out, s.as_bytes(), itoa_buf),
        RespProto::Resp3 => {
            out.push(b',');
            out.extend_from_slice(s.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
}

fn format_score(val: f64) -> String {
    if val == 0.0 {
        "0".to_string()
    } else {
        format!("{val}")
    }
}

#[inline]
fn write_array_header(out: &mut Vec<u8>, len: usize, itoa_buf: &mut ItoaBuffer) {
    out.push(b'*');
    out.extend_from_slice(itoa_buf.format(len).as_bytes());
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn write_map_header(out: &mut Vec<u8>, pairs: usize, proto: RespProto, itoa_buf: &mut ItoaBuffer) {
    match proto {
        RespProto::Resp2 => write_array_header(out, pairs * 2, itoa_buf),
        RespProto::Resp3 => {
            out.push(b'%');
            out.extend_from_slice(itoa_buf.format(pairs).as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
}

#[inline]
fn write_set_header(out: &mut Vec<u8>, len: usize, proto: RespProto, itoa_buf: &mut ItoaBuffer) {
    match proto {
        RespProto::Resp2 => write_array_header(out, len, itoa_buf),
        RespProto::Resp3 => {
            out.push(b'~');
            out.extend_from_slice(itoa_buf.format(len).as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
}

fn write_data_error(out: &mut Vec<u8>, err: &DataError) {
    match err {
        DataError::WrongType => {
            write_error(
                out,
                "WRONGTYPE Operation against a key holding the wrong kind of value",
            );
        }
        DataError::IntegerOverflow => write_error(out, "ERR increment or decrement would overflow"),
        DataError::InvalidArgument(msg) => write_error(out, &format!("ERR {msg}")),
        DataError::LimitExceeded(msg) => write_error(out, &format!("ERR limit exceeded: {msg}")),
        DataError::IdempotencyConflict => write_error(out, "ERR idempotency conflict"),
        DataError::IdempotencyWindowExpired => write_error(out, "ERR idempotency window expired"),
        DataError::StructuralCorruption(msg) => {
            write_error(out, &format!("ERR corruption: {msg}"))
        }
    }
}

fn write_moved(out: &mut Vec<u8>, key: &[u8], redirect: &RouteRedirect, fallback_ep: &str, itoa_buf: &mut ItoaBuffer) {
    let slot = crc16_slot(key);
    let ep = redirect.endpoint_hint.as_deref().unwrap_or(fallback_ep);
    out.extend_from_slice(b"-MOVED ");
    out.extend_from_slice(itoa_buf.format(slot).as_bytes());
    out.push(b' ');
    out.extend_from_slice(ep.as_bytes());
    out.extend_from_slice(b"\r\n");
}

// ---------- Execution Helpers ----------

enum ExecOutcome {
    Ok(DataResponse),
    DataErr(DataError),
    Moved(RouteRedirect),
    InfraErr(String),
}

async fn check_cluster_routing(
    keys: &[&[u8]],
    backend: &RespBackend,
    mode: RespMode,
) -> Result<Option<RouteRedirect>, &'static str> {
    if mode != RespMode::Cluster || keys.is_empty() {
        return Ok(None);
    }
    let first_shard = shard_for_key(keys[0]).as_u16();
    for key in &keys[1..] {
        if shard_for_key(key).as_u16() != first_shard {
            return Err("CROSSSLOT Keys in request don't hash to the same slot");
        }
    }
    match backend {
        RespBackend::Handler {
            route_judge: Some(judge),
            ..
        } => match judge.resolve_shard(first_shard).await {
            RouteDecision::Local { .. } => Ok(None),
            RouteDecision::Redirect(redir) => Ok(Some(redir)),
            RouteDecision::Unavailable => Err("CLUSTERDOWN shard temporarily unavailable"),
        },
        RespBackend::Handler {
            topology: Some(topo),
            local_node_id: Some(local_id),
            ..
        } => {
            if let Some(shard) = topo
                .shards
                .get(first_shard as usize)
                .filter(|s| s.shard_id == first_shard)
                .or_else(|| topo.shards.iter().find(|s| s.shard_id == first_shard))
            {
                let owner = shard.leader_hint.unwrap_or(shard.desired_leader);
                if owner != *local_id {
                    let ep = topo
                        .nodes
                        .iter()
                        .find(|n| n.node_id == owner)
                        .map(|n| n.data_endpoint.clone());
                    return Ok(Some(RouteRedirect {
                        format_version: crate::cluster::ROUTE_REDIRECT_FORMAT_VERSION,
                        route_epoch: shard.epoch,
                        leader_hint: Some(owner),
                        endpoint_hint: ep,
                    }));
                }
            }
            Ok(None)
        }
        _ => Ok(None),
    }
}

async fn exec_data_cmd(
    cmd: DataCommand,
    backend: &RespBackend,
    config: &RespGatewayConfig,
    session: &SessionState,
    req_seq: &AtomicU64,
) -> ExecOutcome {
    if config.require_auth {
        let Some(auth) = config.auth_config.as_ref() else {
            return ExecOutcome::InfraErr("NOAUTH Authentication required.".to_string());
        };
        let Some(role) = session.role else {
            return ExecOutcome::InfraErr("NOAUTH Authentication required.".to_string());
        };
        if !auth.authorize_data_command(role, &cmd) {
            return ExecOutcome::InfraErr(
                "NOPERM this user has no permissions to run the command".to_string(),
            );
        }
    }

    match backend {
        RespBackend::Store { store, clock, .. } => {
            let now_ms = clock.now_ms();
            match store.try_execute_fast_at(now_ms, None, cmd) {
                Ok(Ok(resp)) => ExecOutcome::Ok(resp),
                Ok(Err(err)) => ExecOutcome::DataErr(err),
                Err(err) => ExecOutcome::InfraErr(format!("ERR storage error: {err:?}")),
            }
        }
        RespBackend::Handler { handler, .. } => {
            let shard_id = shard_for_key(cmd.key()).as_u16();
            let req_id = req_seq.fetch_add(1, Ordering::Relaxed);
            let req = RequestV2 {
                request_id: req_id,
                shard_id,
                token: None,
                payload: RequestPayloadV2::Data(cmd),
            };
            let resp = match handler.try_handle_v2_fast(req) {
                Ok(resp) => resp,
                Err(req) => handler.handle_v2(req).await,
            };
            match (resp.status, resp.payload) {
                (Status::Ok, ResponsePayloadV2::Data(data)) => ExecOutcome::Ok(data),
                (_, ResponsePayloadV2::DomainError(err)) => ExecOutcome::DataErr(err),
                (Status::StaleRouteOrNotOwner, ResponsePayloadV2::Redirect(redir)) => {
                    ExecOutcome::Moved(redir)
                }
                (status, _) => ExecOutcome::InfraErr(format!("ERR backend status: {status:?}")),
            }
        }
        RespBackend::Client { client, .. } => match client.execute_command(cmd).await {
            Ok(resp) => ExecOutcome::Ok(resp),
            Err(ClientError::Data(err)) => ExecOutcome::DataErr(err),
            Err(err) => ExecOutcome::InfraErr(format!("ERR proxy error: {err}")),
        },
    }
}

fn require_role(
    config: &RespGatewayConfig,
    session: &SessionState,
    required: PrincipalRole,
) -> Result<(), &'static str> {
    if !config.require_auth {
        return Ok(());
    }
    let Some(role) = session.role else {
        return Err("NOAUTH Authentication required.");
    };
    if !role.allows(required) {
        return Err("NOPERM this user has no permissions to run the command");
    }
    Ok(())
}

fn write_hello_reply(
    out: &mut Vec<u8>,
    proto: RespProto,
    mode: RespMode,
    itoa_buf: &mut ItoaBuffer,
) {
    let role_str = match mode {
        RespMode::Direct | RespMode::Cluster => "master",
        RespMode::Proxy => "proxy",
    };
    let proto_num = match proto {
        RespProto::Resp2 => 2i64,
        RespProto::Resp3 => 3i64,
    };
    write_map_header(out, 7, proto, itoa_buf);
    write_bulk(out, b"server", itoa_buf);
    write_bulk(out, b"homekv", itoa_buf);
    write_bulk(out, b"version", itoa_buf);
    write_bulk(out, SERVER_VERSION.as_bytes(), itoa_buf);
    write_bulk(out, b"proto", itoa_buf);
    write_int(out, proto_num, itoa_buf);
    write_bulk(out, b"id", itoa_buf);
    write_int(out, 1, itoa_buf);
    write_bulk(out, b"mode", itoa_buf);
    write_bulk(out, mode.as_str().as_bytes(), itoa_buf);
    write_bulk(out, b"role", itoa_buf);
    write_bulk(out, role_str.as_bytes(), itoa_buf);
    write_bulk(out, b"modules", itoa_buf);
    write_array_header(out, 0, itoa_buf);
}

fn parse_endpoint_host_port(endpoint: &str) -> (&str, u16) {
    if let Some(rest) = endpoint.strip_prefix('[') {
        if let Some((host, port_s)) = rest.rsplit_once("]:") {
            let port = port_s.parse::<u16>().unwrap_or(6379);
            return (host, port);
        }
    }
    if let Some((host, port_s)) = endpoint.rsplit_once(':') {
        let port = port_s.parse::<u16>().unwrap_or(6379);
        return (host, port);
    }
    (endpoint, 6379)
}

async fn current_topology(backend: &RespBackend) -> Option<TopologySnapshot> {
    match backend {
        RespBackend::Store { local_endpoint, .. } => Some(TopologySnapshot {
            cluster_id: *b"homekv-single001",
            placement_epoch: 1,
            nodes: vec![TopologyNodeInfo {
                node_id: 1,
                data_endpoint: local_endpoint.clone(),
                failure_domain: "local/local-a".to_string(),
            }],
            shards: (0..LOGICAL_SHARD_COUNT as u16)
                .map(|id| TopologyShardInfo {
                    shard_id: id,
                    voters: [1, 1, 1],
                    desired_leader: 1,
                    leader_hint: Some(1),
                    epoch: 1,
                })
                .collect(),
        }),
        RespBackend::Handler {
            topology: Some(topo),
            ..
        } => Some(topo.clone()),
        RespBackend::Handler { local_endpoint, .. } => Some(TopologySnapshot {
            cluster_id: *b"homekv-direct001",
            placement_epoch: 1,
            nodes: vec![TopologyNodeInfo {
                node_id: 1,
                data_endpoint: local_endpoint.clone(),
                failure_domain: "local/local-a".to_string(),
            }],
            shards: Vec::new(),
        }),
        RespBackend::Client { client, .. } => {
            if let Some(t) = client.cached_topology() {
                Some(t)
            } else {
                client.topology().await.ok()
            }
        }
    }
}

fn try_auth_token(config: &RespGatewayConfig, token: &[u8]) -> Result<PrincipalRole, ()> {
    let Some(auth) = config.auth_config.as_ref() else {
        return Err(());
    };
    auth.authenticate_token(token).map_err(|_| ())
}

async fn dispatch_command(
    args: &[&[u8]],
    backend: &RespBackend,
    config: &RespGatewayConfig,
    session: &mut SessionState,
    req_seq: &AtomicU64,
    out: &mut Vec<u8>,
    itoa_buf: &mut ItoaBuffer,
) {
    let mut cmd_buf = [0u8; 32];
    let cmd_name = to_upper_cmd(args[0], &mut cmd_buf);

    // Commands permitted before authentication: HELLO, AUTH, PING, QUIT.
    match cmd_name {
        b"QUIT" => {
            session.quit = true;
            write_ok(out);
            return;
        }
        b"PING" => {
            if args.len() > 2 {
                write_error(out, "ERR wrong number of arguments for 'ping' command");
            } else if args.len() == 2 {
                write_bulk(out, args[1], itoa_buf);
            } else {
                write_simple_str(out, "PONG");
            }
            return;
        }
        b"AUTH" => {
            let token = match args.len() {
                2 => args[1],
                3 => args[2], // AUTH <username> <password>
                _ => {
                    write_error(out, "ERR wrong number of arguments for 'auth' command");
                    return;
                }
            };
            match try_auth_token(config, token) {
                Ok(role) => {
                    session.role = Some(role);
                    session.auth_attempted_failed = false;
                    write_ok(out);
                }
                Err(()) => {
                    // Fail closed: clear any prior session role / mTLS role.
                    session.role = None;
                    session.auth_attempted_failed = true;
                    write_error(
                        out,
                        "WRONGPASS invalid username-password pair or user is disabled.",
                    );
                }
            }
            return;
        }
        b"HELLO" => {
            let mut target_proto = session.proto;
            let mut i = 1usize;
            if i < args.len() {
                match args[i] {
                    b"2" => {
                        target_proto = RespProto::Resp2;
                        i += 1;
                    }
                    b"3" => {
                        target_proto = RespProto::Resp3;
                        i += 1;
                    }
                    _ => {
                        write_error(out, "NOPROTO unsupported protocol version");
                        return;
                    }
                }
            }
            let mut pending_auth: Option<&[u8]> = None;
            while i < args.len() {
                if eq_ascii_icase(args[i], b"AUTH") {
                    if i + 2 >= args.len() {
                        write_error(out, "ERR syntax error in HELLO AUTH option");
                        return;
                    }
                    pending_auth = Some(args[i + 2]);
                    i += 3;
                } else if eq_ascii_icase(args[i], b"SETNAME") {
                    if i + 1 >= args.len() {
                        write_error(out, "ERR syntax error in HELLO SETNAME option");
                        return;
                    }
                    i += 2;
                } else {
                    write_error(out, "ERR syntax error in HELLO option");
                    return;
                }
            }
            if let Some(tok) = pending_auth {
                match try_auth_token(config, tok) {
                    Ok(role) => {
                        session.role = Some(role);
                        session.auth_attempted_failed = false;
                    }
                    Err(()) => {
                        session.role = None;
                        session.auth_attempted_failed = true;
                        write_error(
                            out,
                            "WRONGPASS invalid username-password pair or user is disabled.",
                        );
                        return;
                    }
                }
            }
            session.proto = target_proto;
            write_hello_reply(out, session.proto, config.mode, itoa_buf);
            return;
        }
        _ => {}
    }

    // Fail closed if auth is required and session is unauthenticated.
    if config.require_auth && (session.role.is_none() || session.auth_attempted_failed) {
        write_error(out, "NOAUTH Authentication required.");
        return;
    }

    match cmd_name {
        b"COMMAND" => {
            if let Err(msg) = require_role(config, session, PrincipalRole::ReadOnly) {
                write_error(out, msg);
                return;
            }
            write_array_header(out, 0, itoa_buf);
        }
        b"ROLE" => {
            if let Err(msg) = require_role(config, session, PrincipalRole::ReadOnly) {
                write_error(out, msg);
                return;
            }
            write_array_header(out, 3, itoa_buf);
            write_bulk(out, b"master", itoa_buf);
            write_int(out, 0, itoa_buf);
            write_array_header(out, 0, itoa_buf);
        }
        b"CLUSTER" => {
            if let Err(msg) = require_role(config, session, PrincipalRole::ReadOnly) {
                write_error(out, msg);
                return;
            }
            dispatch_cluster(args, backend, out, itoa_buf).await;
        }
        b"GET" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for 'get' command");
                return;
            }
            let key = args[1];
            if let Some(redir) = match check_cluster_routing(&[key], backend, config.mode).await {
                Ok(r) => r,
                Err(msg) => {
                    write_error(out, msg);
                    return;
                }
            } {
                write_moved(out, key, &redir, backend.local_endpoint(), itoa_buf);
                return;
            }
            let outcome = exec_data_cmd(
                DataCommand::Get { key: key.to_vec() },
                backend,
                config,
                session,
                req_seq,
            )
            .await;
            write_opt_bytes_outcome(out, outcome, key, backend.local_endpoint(), session.proto, itoa_buf);
        }
        b"SET" => {
            if args.len() < 3 {
                write_error(out, "ERR wrong number of arguments for 'set' command");
                return;
            }
            let key = args[1];
            let value = args[2];
            let mut condition = SetCondition::Always;
            let mut ttl = TtlSpec::Clear;
            let mut return_prev = false;
            let mut i = 3usize;
            while i < args.len() {
                if eq_ascii_icase(args[i], b"NX") {
                    if condition != SetCondition::Always {
                        write_error(out, "ERR syntax error");
                        return;
                    }
                    condition = SetCondition::IfAbsent;
                    i += 1;
                } else if eq_ascii_icase(args[i], b"XX") {
                    if condition != SetCondition::Always {
                        write_error(out, "ERR syntax error");
                        return;
                    }
                    condition = SetCondition::IfPresent;
                    i += 1;
                } else if eq_ascii_icase(args[i], b"GET") {
                    return_prev = true;
                    i += 1;
                } else if eq_ascii_icase(args[i], b"KEEPTTL") {
                    ttl = TtlSpec::Keep;
                    i += 1;
                } else if eq_ascii_icase(args[i], b"EX") {
                    if i + 1 >= args.len() {
                        write_error(out, "ERR syntax error");
                        return;
                    }
                    let Ok(secs) = parse_i64(args[i + 1]) else {
                        write_error(out, "ERR value is not an integer or out of range");
                        return;
                    };
                    if secs <= 0 {
                        write_error(out, "ERR invalid expire time in 'set' command");
                        return;
                    }
                    ttl = TtlSpec::RelativeMs((secs as u64).saturating_mul(1000));
                    i += 2;
                } else if eq_ascii_icase(args[i], b"PX") {
                    if i + 1 >= args.len() {
                        write_error(out, "ERR syntax error");
                        return;
                    }
                    let Ok(ms) = parse_i64(args[i + 1]) else {
                        write_error(out, "ERR value is not an integer or out of range");
                        return;
                    };
                    if ms <= 0 {
                        write_error(out, "ERR invalid expire time in 'set' command");
                        return;
                    }
                    ttl = TtlSpec::RelativeMs(ms as u64);
                    i += 2;
                } else {
                    write_error(out, "ERR syntax error");
                    return;
                }
            }
            if let Some(redir) = match check_cluster_routing(&[key], backend, config.mode).await {
                Ok(r) => r,
                Err(msg) => {
                    write_error(out, msg);
                    return;
                }
            } {
                write_moved(out, key, &redir, backend.local_endpoint(), itoa_buf);
                return;
            }
            let outcome = exec_data_cmd(
                DataCommand::Set {
                    key: key.to_vec(),
                    value: value.to_vec(),
                    condition,
                    ttl,
                    return_prev,
                },
                backend,
                config,
                session,
                req_seq,
            )
            .await;
            match outcome {
                ExecOutcome::Ok(DataResponse::Mutation(res)) => {
                    if return_prev {
                        match res.prev_value {
                            Some(DataValue::Bytes(prev)) => write_bulk(out, &prev, itoa_buf),
                            Some(_) => write_error(
                                out,
                                "WRONGTYPE Operation against a key holding the wrong kind of value",
                            ),
                            None => write_null(out, session.proto),
                        }
                    } else if res.applied {
                        write_ok(out);
                    } else {
                        write_null(out, session.proto);
                    }
                }
                ExecOutcome::Ok(_) => write_ok(out),
                ExecOutcome::DataErr(err) => write_data_error(out, &err),
                ExecOutcome::Moved(redir) => {
                    write_moved(out, key, &redir, backend.local_endpoint(), itoa_buf)
                }
                ExecOutcome::InfraErr(msg) => write_error(out, &msg),
            }
        }
        b"SCAN" => {
            if args.len() < 2 {
                write_error(out, "ERR wrong number of arguments for 'scan' command");
                return;
            }
            if config.require_auth {
                if let Err(msg) = require_role(config, session, PrincipalRole::ReadOnly) {
                    write_error(out, msg);
                    return;
                }
            }
            let limits = crate::data_plane::CodecLimitsV2::default();
            let (mut shard_id, mut start_key) =
                match parse_resp_scan_cursor(args[1], limits.base.max_key) {
                    Ok(c) => c,
                    Err(msg) => {
                        write_error(out, msg);
                        return;
                    }
                };
            let mut pattern: Option<&[u8]> = None;
            let mut count: usize = 10;
            let mut type_filter: Option<ValueType> = None;
            let mut i = 2;
            while i < args.len() {
                let mut opt_buf = [0u8; 32];
                let opt = to_upper_cmd(args[i], &mut opt_buf);
                match opt {
                    b"MATCH" => {
                        if i + 1 >= args.len() {
                            write_error(out, "ERR syntax error");
                            return;
                        }
                        if args[i + 1].len() > limits.base.max_key {
                            write_error(out, "ERR match pattern too large");
                            return;
                        }
                        pattern = Some(args[i + 1]);
                        i += 2;
                    }
                    b"COUNT" => {
                        if i + 1 >= args.len() {
                            write_error(out, "ERR syntax error");
                            return;
                        }
                        match parse_i64(args[i + 1]) {
                            Ok(n) if n > 0 && (n as usize) <= limits.max_command_elements => {
                                count = n as usize;
                            }
                            _ => {
                                write_error(
                                    out,
                                    "ERR value is not an integer or out of range",
                                );
                                return;
                            }
                        }
                        i += 2;
                    }
                    b"TYPE" => {
                        if i + 1 >= args.len() {
                            write_error(out, "ERR syntax error");
                            return;
                        }
                        match parse_resp_value_type(args[i + 1]) {
                            Some(vt) => type_filter = Some(vt),
                            None => {
                                write_error(out, "ERR invalid TYPE filter");
                                return;
                            }
                        }
                        i += 2;
                    }
                    _ => {
                        write_error(out, "ERR syntax error");
                        return;
                    }
                }
            }
            let mut keys_out: Vec<Vec<u8>> = Vec::with_capacity(count.min(256));
            let mut next_cursor = "0".to_string();
            let batch_limit = (count.max(16)).min(limits.max_command_elements) as u32;
            let mut shards_visited = 0usize;
            const MAX_SHARDS_PER_SCAN: usize = 64;
            while shard_id < crate::storage::LOGICAL_SHARD_COUNT {
                let q = crate::data_plane::ShardScanQuery {
                    start_key: start_key.clone(),
                    end_key: None,
                    prefix: None,
                    limit: batch_limit,
                    include_values: false,
                };
                let page = match exec_shard_scan(shard_id, q, backend, req_seq).await {
                    Ok(p) => p,
                    Err(msg) => {
                        write_error(out, &msg);
                        return;
                    }
                };
                let mut stopped_mid_page = false;
                for (idx, entry) in page.entries.iter().enumerate() {
                    let type_ok = type_filter.is_none_or(|ft| entry.value_type == ft);
                    let match_ok = pattern.is_none_or(|pat| glob_match_iterative(pat, &entry.key));
                    if type_ok && match_ok {
                        keys_out.push(entry.key.clone());
                        if keys_out.len() >= count {
                            if let Some(next_e) = page.entries.get(idx + 1) {
                                next_cursor = format_resp_scan_cursor(shard_id, &next_e.key);
                            } else if let Some(ref cur) = page.next_start_key {
                                next_cursor = format_resp_scan_cursor(shard_id, cur);
                            } else if shard_id + 1 < crate::storage::LOGICAL_SHARD_COUNT {
                                next_cursor = format_resp_scan_cursor(shard_id + 1, &[]);
                            }
                            stopped_mid_page = true;
                            break;
                        }
                    }
                }
                if stopped_mid_page {
                    break;
                }
                if let Some(next_k) = page.next_start_key {
                    start_key = next_k;
                    // Bounded work per call: return progress cursor if we hit page cap with filters active.
                    next_cursor = format_resp_scan_cursor(shard_id, &start_key);
                    break;
                }
                shard_id += 1;
                start_key.clear();
                shards_visited += 1;
                if shards_visited >= MAX_SHARDS_PER_SCAN
                    && shard_id < crate::storage::LOGICAL_SHARD_COUNT
                {
                    next_cursor = format_resp_scan_cursor(shard_id, &[]);
                    break;
                }
            }
            write_array_header(out, 2, itoa_buf);
            write_bulk(out, next_cursor.as_bytes(), itoa_buf);
            write_array_header(out, keys_out.len(), itoa_buf);
            for k in &keys_out {
                write_bulk(out, k, itoa_buf);
            }
        }
        b"HKV.SCAN" => {
            if args.len() < 3 {
                write_error(out, "ERR wrong number of arguments for 'hkv.scan' command");
                return;
            }
            if config.require_auth {
                if let Err(msg) = require_role(config, session, PrincipalRole::ReadOnly) {
                    write_error(out, msg);
                    return;
                }
            }
            let limits = crate::data_plane::CodecLimitsV2::default();
            let start_key = args[1].to_vec();
            let end_key = if args[2].is_empty() {
                None
            } else {
                Some(args[2].to_vec())
            };
            let mut prefix: Option<Vec<u8>> = None;
            let mut limit: u32 = 100;
            let mut include_values = false;
            let mut shard_filter: Option<u16> = None;
            let mut i = 3;
            while i < args.len() {
                let mut opt_buf = [0u8; 32];
                let opt = to_upper_cmd(args[i], &mut opt_buf);
                match opt {
                    b"PREFIX" => {
                        if i + 1 >= args.len() {
                            write_error(out, "ERR syntax error");
                            return;
                        }
                        prefix = Some(args[i + 1].to_vec());
                        i += 2;
                    }
                    b"LIMIT" => {
                        if i + 1 >= args.len() {
                            write_error(out, "ERR syntax error");
                            return;
                        }
                        match parse_i64(args[i + 1]) {
                            Ok(n) if n > 0 && (n as usize) <= limits.max_command_elements => {
                                limit = n as u32;
                            }
                            _ => {
                                write_error(
                                    out,
                                    "ERR value is not an integer or out of range",
                                );
                                return;
                            }
                        }
                        i += 2;
                    }
                    b"WITHVALUES" => {
                        include_values = true;
                        i += 1;
                    }
                    b"SHARD" => {
                        if i + 1 >= args.len() {
                            write_error(out, "ERR syntax error");
                            return;
                        }
                        match parse_i64(args[i + 1]) {
                            Ok(n) if (0..=crate::data_plane::MAX_SHARD_ID as i64).contains(&n) => {
                                shard_filter = Some(n as u16);
                            }
                            _ => {
                                write_error(out, "ERR shard id out of range (0..=1023)");
                                return;
                            }
                        }
                        i += 2;
                    }
                    _ => {
                        write_error(out, "ERR syntax error");
                        return;
                    }
                }
            }
            let query = crate::data_plane::ShardScanQuery {
                start_key,
                end_key,
                prefix,
                limit,
                include_values,
            };
            if let Err(err) = crate::data_plane::validate_shard_scan_query(None, &query, limits) {
                write_error(out, &format!("ERR invalid scan query: {err:?}"));
                return;
            }
            let page = match shard_filter {
                Some(sid) => exec_shard_scan(sid, query, backend, req_seq).await,
                None => exec_scan_all(query, backend, req_seq).await,
            };
            match page {
                Ok(page) => {
                    write_array_header(out, 2, itoa_buf);
                    write_array_header(out, page.entries.len(), itoa_buf);
                    for entry in &page.entries {
                        let vt_str = match entry.value_type {
                            ValueType::Bytes => "bytes",
                            ValueType::Int64 => "int64",
                            ValueType::Hash => "hash",
                            ValueType::List => "list",
                            ValueType::Set => "set",
                            ValueType::ZSet => "zset",
                        };
                        let tuple_len = if include_values { 4 } else { 3 };
                        write_array_header(out, tuple_len, itoa_buf);
                        write_bulk(out, &entry.key, itoa_buf);
                        write_bulk(out, vt_str.as_bytes(), itoa_buf);
                        write_int(out, entry.version as i64, itoa_buf);
                        if include_values {
                            match &entry.value {
                                Some(v) => write_bulk(out, v, itoa_buf),
                                None => write_null(out, session.proto),
                            }
                        }
                    }
                    match &page.next_start_key {
                        Some(k) => write_bulk(out, k, itoa_buf),
                        None => write_null(out, session.proto),
                    }
                }
                Err(msg) => write_error(out, &msg),
            }
        }
        b"MGET" => {
            if args.len() < 2 {
                write_error(out, "ERR wrong number of arguments for 'mget' command");
                return;
            }
            let keys = &args[1..];
            if let Some(redir) = match check_cluster_routing(keys, backend, config.mode).await {
                Ok(r) => r,
                Err(msg) => {
                    write_error(out, msg);
                    return;
                }
            } {
                write_moved(out, keys[0], &redir, backend.local_endpoint(), itoa_buf);
                return;
            }
            if config.require_auth {
                if let Err(msg) = require_role(config, session, PrincipalRole::ReadOnly) {
                    write_error(out, msg);
                    return;
                }
            }
            let mut results = Vec::with_capacity(keys.len());
            for &key in keys {
                match exec_data_cmd(
                    DataCommand::Get { key: key.to_vec() },
                    backend,
                    config,
                    session,
                    req_seq,
                )
                .await
                {
                    ExecOutcome::Ok(DataResponse::OptBytes(v)) => results.push(v),
                    ExecOutcome::Ok(_) => results.push(None),
                    ExecOutcome::DataErr(err) => {
                        write_data_error(out, &err);
                        return;
                    }
                    ExecOutcome::Moved(redir) => {
                        write_moved(out, key, &redir, backend.local_endpoint(), itoa_buf);
                        return;
                    }
                    ExecOutcome::InfraErr(msg) => {
                        write_error(out, &msg);
                        return;
                    }
                }
            }
            write_array_header(out, results.len(), itoa_buf);
            for item in results {
                match item {
                    Some(v) => write_bulk(out, &v, itoa_buf),
                    None => write_null(out, session.proto),
                }
            }
        }
        b"MSET" => {
            if args.len() < 3 || (args.len() - 1) % 2 != 0 {
                write_error(out, "ERR wrong number of arguments for 'mset' command");
                return;
            }
            let keys: Vec<&[u8]> = args[1..].chunks_exact(2).map(|p| p[0]).collect();
            if let Some(redir) = match check_cluster_routing(&keys, backend, config.mode).await {
                Ok(r) => r,
                Err(msg) => {
                    write_error(out, msg);
                    return;
                }
            } {
                write_moved(out, keys[0], &redir, backend.local_endpoint(), itoa_buf);
                return;
            }
            if config.require_auth {
                if let Err(msg) = require_role(config, session, PrincipalRole::ReadWrite) {
                    write_error(out, msg);
                    return;
                }
            }
            for pair in args[1..].chunks_exact(2) {
                match exec_data_cmd(
                    DataCommand::Set {
                        key: pair[0].to_vec(),
                        value: pair[1].to_vec(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                    backend,
                    config,
                    session,
                    req_seq,
                )
                .await
                {
                    ExecOutcome::Ok(_) => {}
                    ExecOutcome::DataErr(err) => {
                        write_data_error(out, &err);
                        return;
                    }
                    ExecOutcome::Moved(redir) => {
                        write_moved(out, pair[0], &redir, backend.local_endpoint(), itoa_buf);
                        return;
                    }
                    ExecOutcome::InfraErr(msg) => {
                        write_error(out, &msg);
                        return;
                    }
                }
            }
            write_ok(out);
        }
        b"DEL" => {
            if args.len() < 2 {
                write_error(out, "ERR wrong number of arguments for 'del' command");
                return;
            }
            let keys = &args[1..];
            if let Some(redir) = match check_cluster_routing(keys, backend, config.mode).await {
                Ok(r) => r,
                Err(msg) => {
                    write_error(out, msg);
                    return;
                }
            } {
                write_moved(out, keys[0], &redir, backend.local_endpoint(), itoa_buf);
                return;
            }
            if config.require_auth {
                if let Err(msg) = require_role(config, session, PrincipalRole::ReadWrite) {
                    write_error(out, msg);
                    return;
                }
            }
            let mut deleted = 0u64;
            for &key in keys {
                match exec_data_cmd(
                    DataCommand::Del {
                        key: key.to_vec(),
                        condition: DeleteCondition::Always,
                        return_prev: false,
                    },
                    backend,
                    config,
                    session,
                    req_seq,
                )
                .await
                {
                    ExecOutcome::Ok(DataResponse::Mutation(res)) => {
                        if res.applied {
                            deleted += 1;
                        }
                    }
                    ExecOutcome::Ok(_) => {}
                    ExecOutcome::DataErr(err) => {
                        write_data_error(out, &err);
                        return;
                    }
                    ExecOutcome::Moved(redir) => {
                        write_moved(out, key, &redir, backend.local_endpoint(), itoa_buf);
                        return;
                    }
                    ExecOutcome::InfraErr(msg) => {
                        write_error(out, &msg);
                        return;
                    }
                }
            }
            write_uint(out, deleted, itoa_buf);
        }
        b"EXISTS" => {
            if args.len() < 2 {
                write_error(out, "ERR wrong number of arguments for 'exists' command");
                return;
            }
            let keys = &args[1..];
            if let Some(redir) = match check_cluster_routing(keys, backend, config.mode).await {
                Ok(r) => r,
                Err(msg) => {
                    write_error(out, msg);
                    return;
                }
            } {
                write_moved(out, keys[0], &redir, backend.local_endpoint(), itoa_buf);
                return;
            }
            if config.require_auth {
                if let Err(msg) = require_role(config, session, PrincipalRole::ReadOnly) {
                    write_error(out, msg);
                    return;
                }
            }
            let mut count = 0u64;
            for &key in keys {
                match exec_data_cmd(
                    DataCommand::Exists { key: key.to_vec() },
                    backend,
                    config,
                    session,
                    req_seq,
                )
                .await
                {
                    ExecOutcome::Ok(DataResponse::Bool(true)) => count += 1,
                    ExecOutcome::Ok(_) => {}
                    ExecOutcome::DataErr(err) => {
                        write_data_error(out, &err);
                        return;
                    }
                    ExecOutcome::Moved(redir) => {
                        write_moved(out, key, &redir, backend.local_endpoint(), itoa_buf);
                        return;
                    }
                    ExecOutcome::InfraErr(msg) => {
                        write_error(out, &msg);
                        return;
                    }
                }
            }
            write_uint(out, count, itoa_buf);
        }
        b"TYPE" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for 'type' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(DataCommand::Type { key: key.to_vec() }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::OptType(opt))) => {
                    let s = match opt {
                        None => "none",
                        Some(ValueType::Bytes | ValueType::Int64) => "string",
                        Some(ValueType::Hash) => "hash",
                        Some(ValueType::List) => "list",
                        Some(ValueType::Set) => "set",
                        Some(ValueType::ZSet) => "zset",
                    };
                    write_simple_str(out, s);
                }
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"EXPIRE" | b"PEXPIRE" => {
            if args.len() != 3 {
                write_error(out, "ERR wrong number of arguments for expire command");
                return;
            }
            let Ok(ttl_val) = parse_i64(args[2]) else {
                write_error(out, "ERR value is not an integer or out of range");
                return;
            };
            let key = args[1];
            let cmd = if cmd_name == b"EXPIRE" {
                DataCommand::Expire {
                    key: key.to_vec(),
                    seconds: ttl_val,
                }
            } else {
                DataCommand::PExpire {
                    key: key.to_vec(),
                    milliseconds: ttl_val,
                }
            };
            match run_routed_cmd(cmd, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Bool(b))) => write_uint(out, u64::from(b), itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"TTL" | b"PTTL" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for ttl command");
                return;
            }
            let key = args[1];
            let cmd = if cmd_name == b"TTL" {
                DataCommand::Ttl { key: key.to_vec() }
            } else {
                DataCommand::PTtl { key: key.to_vec() }
            };
            match run_routed_cmd(cmd, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Int(v))) => write_int(out, v, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"PERSIST" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for 'persist' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(DataCommand::Persist { key: key.to_vec() }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Bool(b))) => write_uint(out, u64::from(b), itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"INCR" | b"DECR" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for counter command");
                return;
            }
            let key = args[1];
            let cmd = if cmd_name == b"INCR" {
                DataCommand::Incr { key: key.to_vec() }
            } else {
                DataCommand::Decr { key: key.to_vec() }
            };
            match run_routed_cmd(cmd, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Int(v))) => write_int(out, v, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"INCRBY" | b"DECRBY" => {
            if args.len() != 3 {
                write_error(out, "ERR wrong number of arguments for counter command");
                return;
            }
            let Ok(delta) = parse_i64(args[2]) else {
                write_error(out, "ERR value is not an integer or out of range");
                return;
            };
            let key = args[1];
            let cmd = if cmd_name == b"INCRBY" {
                DataCommand::IncrBy {
                    key: key.to_vec(),
                    delta,
                }
            } else {
                DataCommand::DecrBy {
                    key: key.to_vec(),
                    delta,
                }
            };
            match run_routed_cmd(cmd, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Int(v))) => write_int(out, v, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        // Hash commands
        b"HSET" => {
            if args.len() < 4 || (args.len() - 2) % 2 != 0 {
                write_error(out, "ERR wrong number of arguments for 'hset' command");
                return;
            }
            let key = args[1];
            let entries = args[2..]
                .chunks_exact(2)
                .map(|p| (p[0].to_vec(), p[1].to_vec()))
                .collect();
            match run_routed_cmd(DataCommand::HSet { key: key.to_vec(), entries }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"HGET" => {
            if args.len() != 3 {
                write_error(out, "ERR wrong number of arguments for 'hget' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(
                DataCommand::HGet {
                    key: key.to_vec(),
                    field: args[2].to_vec(),
                },
                key,
                backend,
                config,
                session,
                req_seq,
            )
            .await
            {
                Ok(outcome) => write_opt_bytes_outcome(out, outcome, key, backend.local_endpoint(), session.proto, itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"HMGET" => {
            if args.len() < 3 {
                write_error(out, "ERR wrong number of arguments for 'hmget' command");
                return;
            }
            let key = args[1];
            let fields = args[2..].iter().map(|f| f.to_vec()).collect();
            match run_routed_cmd(DataCommand::HmGet { key: key.to_vec(), fields }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::OptBytesList(list))) => {
                    write_array_header(out, list.len(), itoa_buf);
                    for item in list {
                        match item {
                            Some(b) => write_bulk(out, &b, itoa_buf),
                            None => write_null(out, session.proto),
                        }
                    }
                }
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"HDEL" => {
            if args.len() < 3 {
                write_error(out, "ERR wrong number of arguments for 'hdel' command");
                return;
            }
            let key = args[1];
            let fields = args[2..].iter().map(|f| f.to_vec()).collect();
            match run_routed_cmd(DataCommand::HDel { key: key.to_vec(), fields }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"HGETALL" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for 'hgetall' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(DataCommand::HGetAll { key: key.to_vec() }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::FieldValues(pairs))) => {
                    write_map_header(out, pairs.len(), session.proto, itoa_buf);
                    for (f, v) in pairs {
                        write_bulk(out, &f, itoa_buf);
                        write_bulk(out, &v, itoa_buf);
                    }
                }
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"HLEN" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for 'hlen' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(DataCommand::HLen { key: key.to_vec() }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"HEXISTS" => {
            if args.len() != 3 {
                write_error(out, "ERR wrong number of arguments for 'hexists' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(
                DataCommand::HExists {
                    key: key.to_vec(),
                    field: args[2].to_vec(),
                },
                key,
                backend,
                config,
                session,
                req_seq,
            )
            .await
            {
                Ok(ExecOutcome::Ok(DataResponse::Bool(b))) => write_bool_resp3(out, b, session.proto),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"HINCRBY" => {
            if args.len() != 4 {
                write_error(out, "ERR wrong number of arguments for 'hincrby' command");
                return;
            }
            let Ok(delta) = parse_i64(args[3]) else {
                write_error(out, "ERR value is not an integer or out of range");
                return;
            };
            let key = args[1];
            match run_routed_cmd(
                DataCommand::HIncrBy {
                    key: key.to_vec(),
                    field: args[2].to_vec(),
                    delta,
                },
                key,
                backend,
                config,
                session,
                req_seq,
            )
            .await
            {
                Ok(ExecOutcome::Ok(DataResponse::Int(v))) => write_int(out, v, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        // List commands
        b"LPUSH" | b"RPUSH" => {
            if args.len() < 3 {
                write_error(out, "ERR wrong number of arguments for list push command");
                return;
            }
            let key = args[1];
            let values = args[2..].iter().map(|v| v.to_vec()).collect();
            let cmd = if cmd_name == b"LPUSH" {
                DataCommand::LPush {
                    key: key.to_vec(),
                    values,
                }
            } else {
                DataCommand::RPush {
                    key: key.to_vec(),
                    values,
                }
            };
            match run_routed_cmd(cmd, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"LPOP" | b"RPOP" => {
            if args.len() != 2 && args.len() != 3 {
                write_error(out, "ERR wrong number of arguments for list pop command");
                return;
            }
            let has_count = args.len() == 3;
            let count = if has_count {
                match parse_non_negative_usize(args[2]) {
                    Some(c) => c,
                    None => {
                        write_error(out, "ERR value is not an integer or out of range");
                        return;
                    }
                }
            } else {
                1
            };
            let key = args[1];
            let cmd = if cmd_name == b"LPOP" {
                DataCommand::LPop {
                    key: key.to_vec(),
                    count,
                }
            } else {
                DataCommand::RPop {
                    key: key.to_vec(),
                    count,
                }
            };
            match run_routed_cmd(cmd, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::BytesList(items))) => {
                    if has_count {
                        write_array_header(out, items.len(), itoa_buf);
                        for item in items {
                            write_bulk(out, &item, itoa_buf);
                        }
                    } else if let Some(first) = items.first() {
                        write_bulk(out, first, itoa_buf);
                    } else {
                        write_null(out, session.proto);
                    }
                }
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"LINDEX" => {
            if args.len() != 3 {
                write_error(out, "ERR wrong number of arguments for 'lindex' command");
                return;
            }
            let Ok(index) = parse_i64(args[2]) else {
                write_error(out, "ERR value is not an integer or out of range");
                return;
            };
            let key = args[1];
            match run_routed_cmd(
                DataCommand::LIndex {
                    key: key.to_vec(),
                    index,
                },
                key,
                backend,
                config,
                session,
                req_seq,
            )
            .await
            {
                Ok(outcome) => write_opt_bytes_outcome(out, outcome, key, backend.local_endpoint(), session.proto, itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"LRANGE" => {
            if args.len() != 4 {
                write_error(out, "ERR wrong number of arguments for 'lrange' command");
                return;
            }
            let (Ok(start), Ok(stop)) = (parse_i64(args[2]), parse_i64(args[3])) else {
                write_error(out, "ERR value is not an integer or out of range");
                return;
            };
            let key = args[1];
            match run_routed_cmd(
                DataCommand::LRange {
                    key: key.to_vec(),
                    start,
                    stop,
                },
                key,
                backend,
                config,
                session,
                req_seq,
            )
            .await
            {
                Ok(ExecOutcome::Ok(DataResponse::BytesList(items))) => {
                    write_array_header(out, items.len(), itoa_buf);
                    for item in items {
                        write_bulk(out, &item, itoa_buf);
                    }
                }
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"LLEN" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for 'llen' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(DataCommand::LLen { key: key.to_vec() }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        // Set commands
        b"SADD" | b"SREM" => {
            if args.len() < 3 {
                write_error(out, "ERR wrong number of arguments for set command");
                return;
            }
            let key = args[1];
            let members = args[2..].iter().map(|m| m.to_vec()).collect();
            let cmd = if cmd_name == b"SADD" {
                DataCommand::SAdd {
                    key: key.to_vec(),
                    members,
                }
            } else {
                DataCommand::SRem {
                    key: key.to_vec(),
                    members,
                }
            };
            match run_routed_cmd(cmd, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"SISMEMBER" => {
            if args.len() != 3 {
                write_error(out, "ERR wrong number of arguments for 'sismember' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(
                DataCommand::SIsMember {
                    key: key.to_vec(),
                    member: args[2].to_vec(),
                },
                key,
                backend,
                config,
                session,
                req_seq,
            )
            .await
            {
                Ok(ExecOutcome::Ok(DataResponse::Bool(b))) => write_bool_resp3(out, b, session.proto),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"SMEMBERS" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for 'smembers' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(DataCommand::SMembers { key: key.to_vec() }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::BytesList(members))) => {
                    write_set_header(out, members.len(), session.proto, itoa_buf);
                    for m in members {
                        write_bulk(out, &m, itoa_buf);
                    }
                }
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"SCARD" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for 'scard' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(DataCommand::SCard { key: key.to_vec() }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        // Sorted Set commands
        b"ZADD" => {
            if args.len() < 4 {
                write_error(out, "ERR wrong number of arguments for 'zadd' command");
                return;
            }
            let key = args[1];
            let mut options = ZAddOptions::default();
            let mut i = 2usize;
            while i < args.len() {
                if eq_ascii_icase(args[i], b"NX") {
                    options.nx = true;
                    i += 1;
                } else if eq_ascii_icase(args[i], b"XX") {
                    options.xx = true;
                    i += 1;
                } else if eq_ascii_icase(args[i], b"GT") {
                    options.gt = true;
                    i += 1;
                } else if eq_ascii_icase(args[i], b"LT") {
                    options.lt = true;
                    i += 1;
                } else if eq_ascii_icase(args[i], b"CH") {
                    options.ch = true;
                    i += 1;
                } else {
                    break;
                }
            }
            if i >= args.len() || (args.len() - i) % 2 != 0 {
                write_error(out, "ERR syntax error");
                return;
            }
            let mut items = Vec::with_capacity((args.len() - i) / 2);
            while i < args.len() {
                let Ok(raw_score) = parse_f64(args[i]) else {
                    write_error(out, "ERR value is not a valid float");
                    return;
                };
                let Ok(score) = TotalF64::new(raw_score) else {
                    write_error(out, "ERR value is not a valid float");
                    return;
                };
                items.push((score, args[i + 1].to_vec()));
                i += 2;
            }
            match run_routed_cmd(
                DataCommand::ZAdd {
                    key: key.to_vec(),
                    options,
                    items,
                },
                key,
                backend,
                config,
                session,
                req_seq,
            )
            .await
            {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"ZINCRBY" => {
            if args.len() != 4 {
                write_error(out, "ERR wrong number of arguments for 'zincrby' command");
                return;
            }
            let Ok(delta) = parse_f64(args[2]) else {
                write_error(out, "ERR value is not a valid float");
                return;
            };
            let key = args[1];
            match run_routed_cmd(
                DataCommand::ZIncrBy {
                    key: key.to_vec(),
                    delta,
                    member: args[3].to_vec(),
                },
                key,
                backend,
                config,
                session,
                req_seq,
            )
            .await
            {
                Ok(ExecOutcome::Ok(DataResponse::Score(s))) => {
                    write_double(out, s.get(), session.proto, itoa_buf)
                }
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"ZREM" => {
            if args.len() < 3 {
                write_error(out, "ERR wrong number of arguments for 'zrem' command");
                return;
            }
            let key = args[1];
            let members = args[2..].iter().map(|m| m.to_vec()).collect();
            match run_routed_cmd(DataCommand::ZRem { key: key.to_vec(), members }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"ZSCORE" => {
            if args.len() != 3 {
                write_error(out, "ERR wrong number of arguments for 'zscore' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(
                DataCommand::ZScore {
                    key: key.to_vec(),
                    member: args[2].to_vec(),
                },
                key,
                backend,
                config,
                session,
                req_seq,
            )
            .await
            {
                Ok(ExecOutcome::Ok(DataResponse::OptScore(Some(s)))) => {
                    write_double(out, s.get(), session.proto, itoa_buf)
                }
                Ok(ExecOutcome::Ok(DataResponse::OptScore(None))) => write_null(out, session.proto),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"ZRANK" | b"ZREVRANK" => {
            if args.len() != 3 {
                write_error(out, "ERR wrong number of arguments for zrank command");
                return;
            }
            let key = args[1];
            let cmd = if cmd_name == b"ZRANK" {
                DataCommand::ZRank {
                    key: key.to_vec(),
                    member: args[2].to_vec(),
                }
            } else {
                DataCommand::ZRevRank {
                    key: key.to_vec(),
                    member: args[2].to_vec(),
                }
            };
            match run_routed_cmd(cmd, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::OptUint(Some(r)))) => write_uint(out, r, itoa_buf),
                Ok(ExecOutcome::Ok(DataResponse::OptUint(None))) => write_null(out, session.proto),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"ZRANGE" | b"ZREVRANGE" => {
            if args.len() != 4 && args.len() != 5 {
                write_error(out, "ERR wrong number of arguments for zrange command");
                return;
            }
            let (Ok(start), Ok(stop)) = (parse_i64(args[2]), parse_i64(args[3])) else {
                write_error(out, "ERR value is not an integer or out of range");
                return;
            };
            let with_scores = if args.len() == 5 {
                if eq_ascii_icase(args[4], b"WITHSCORES") {
                    true
                } else {
                    write_error(out, "ERR syntax error");
                    return;
                }
            } else {
                false
            };
            let key = args[1];
            let cmd = if cmd_name == b"ZRANGE" {
                DataCommand::ZRange {
                    key: key.to_vec(),
                    start,
                    stop,
                }
            } else {
                DataCommand::ZRevRange {
                    key: key.to_vec(),
                    start,
                    stop,
                }
            };
            match run_routed_cmd(cmd, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::ScoredMembers(items))) => {
                    if !with_scores {
                        write_array_header(out, items.len(), itoa_buf);
                        for (member, _) in items {
                            write_bulk(out, &member, itoa_buf);
                        }
                    } else if session.proto == RespProto::Resp3 {
                        write_array_header(out, items.len(), itoa_buf);
                        for (member, score) in items {
                            write_array_header(out, 2, itoa_buf);
                            write_bulk(out, &member, itoa_buf);
                            write_double(out, score.get(), session.proto, itoa_buf);
                        }
                    } else {
                        write_array_header(out, items.len() * 2, itoa_buf);
                        for (member, score) in items {
                            write_bulk(out, &member, itoa_buf);
                            write_double(out, score.get(), session.proto, itoa_buf);
                        }
                    }
                }
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        b"ZCARD" => {
            if args.len() != 2 {
                write_error(out, "ERR wrong number of arguments for 'zcard' command");
                return;
            }
            let key = args[1];
            match run_routed_cmd(DataCommand::ZCard { key: key.to_vec() }, key, backend, config, session, req_seq).await {
                Ok(ExecOutcome::Ok(DataResponse::Uint(n))) => write_uint(out, n, itoa_buf),
                Ok(other) => write_fallback_outcome(out, other, key, backend.local_endpoint(), itoa_buf),
                Err(msg) => write_error(out, msg),
            }
        }
        _ => {
            let disp = String::from_utf8_lossy(args[0]);
            write_error(out, &format!("ERR unknown command '{disp}'"));
        }
    }
}

async fn run_routed_cmd(
    cmd: DataCommand,
    key: &[u8],
    backend: &RespBackend,
    config: &RespGatewayConfig,
    session: &SessionState,
    req_seq: &AtomicU64,
) -> Result<ExecOutcome, &'static str> {
    if let Some(redir) = check_cluster_routing(&[key], backend, config.mode).await? {
        return Ok(ExecOutcome::Moved(redir));
    }
    Ok(exec_data_cmd(cmd, backend, config, session, req_seq).await)
}

fn write_opt_bytes_outcome(
    out: &mut Vec<u8>,
    outcome: ExecOutcome,
    key: &[u8],
    fallback_ep: &str,
    proto: RespProto,
    itoa_buf: &mut ItoaBuffer,
) {
    match outcome {
        ExecOutcome::Ok(DataResponse::OptBytes(Some(b))) => write_bulk(out, &b, itoa_buf),
        ExecOutcome::Ok(DataResponse::OptBytes(None)) => write_null(out, proto),
        other => write_fallback_outcome(out, other, key, fallback_ep, itoa_buf),
    }
}

fn write_fallback_outcome(
    out: &mut Vec<u8>,
    outcome: ExecOutcome,
    key: &[u8],
    fallback_ep: &str,
    itoa_buf: &mut ItoaBuffer,
) {
    match outcome {
        ExecOutcome::DataErr(err) => write_data_error(out, &err),
        ExecOutcome::Moved(redir) => write_moved(out, key, &redir, fallback_ep, itoa_buf),
        ExecOutcome::InfraErr(msg) => write_error(out, &msg),
        ExecOutcome::Ok(_) => write_error(out, "ERR unexpected response variant"),
    }
}

async fn dispatch_cluster(
    args: &[&[u8]],
    backend: &RespBackend,
    out: &mut Vec<u8>,
    itoa_buf: &mut ItoaBuffer,
) {
    if args.len() < 2 {
        write_error(out, "ERR wrong number of arguments for 'cluster' command");
        return;
    }
    let mut sub_buf = [0u8; 32];
    let sub = to_upper_cmd(args[1], &mut sub_buf);
    let topo = current_topology(backend).await;

    match sub {
        b"INFO" => {
            let known_nodes = topo.as_ref().map_or(1, |t| t.nodes.len().max(1));
            let epoch = topo.as_ref().map_or(1, |t| t.placement_epoch);
            let info = format!(
                "cluster_state:ok\r\ncluster_slots_assigned:{REDIS_CLUSTER_SLOTS}\r\ncluster_slots_ok:{REDIS_CLUSTER_SLOTS}\r\ncluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:{known_nodes}\r\ncluster_size:{known_nodes}\r\ncluster_current_epoch:{epoch}\r\n"
            );
            write_bulk(out, info.as_bytes(), itoa_buf);
        }
        b"SLOTS" => {
            let ranges = build_slot_ranges(topo.as_ref(), backend.local_endpoint());
            write_array_header(out, ranges.len(), itoa_buf);
            for (start, end, ep, node_id) in ranges {
                let (host, port) = parse_endpoint_host_port(&ep);
                write_array_header(out, 3, itoa_buf);
                write_uint(out, u64::from(start), itoa_buf);
                write_uint(out, u64::from(end), itoa_buf);
                write_array_header(out, 3, itoa_buf);
                write_bulk(out, host.as_bytes(), itoa_buf);
                write_uint(out, u64::from(port), itoa_buf);
                let id_str = format!("node-{node_id}");
                write_bulk(out, id_str.as_bytes(), itoa_buf);
            }
        }
        b"SHARDS" => {
            let ranges = build_slot_ranges(topo.as_ref(), backend.local_endpoint());
            write_array_header(out, ranges.len(), itoa_buf);
            for (start, end, ep, node_id) in ranges {
                let (host, port) = parse_endpoint_host_port(&ep);
                write_array_header(out, 4, itoa_buf);
                write_bulk(out, b"slots", itoa_buf);
                write_array_header(out, 2, itoa_buf);
                write_uint(out, u64::from(start), itoa_buf);
                write_uint(out, u64::from(end), itoa_buf);
                write_bulk(out, b"nodes", itoa_buf);
                write_array_header(out, 1, itoa_buf);
                write_array_header(out, 8, itoa_buf);
                write_bulk(out, b"id", itoa_buf);
                let id_str = format!("node-{node_id}");
                write_bulk(out, id_str.as_bytes(), itoa_buf);
                write_bulk(out, b"endpoint", itoa_buf);
                write_bulk(out, host.as_bytes(), itoa_buf);
                write_bulk(out, b"port", itoa_buf);
                write_uint(out, u64::from(port), itoa_buf);
                write_bulk(out, b"role", itoa_buf);
                write_bulk(out, b"master", itoa_buf);
            }
        }
        _ => write_error(out, "ERR unknown CLUSTER subcommand"),
    }
}

fn build_slot_ranges(
    topo: Option<&TopologySnapshot>,
    fallback_ep: &str,
) -> Vec<(u16, u16, String, u64)> {
    let Some(topo) = topo else {
        return vec![(0, REDIS_CLUSTER_SLOTS - 1, fallback_ep.to_string(), 1)];
    };
    if topo.nodes.is_empty() {
        return vec![(0, REDIS_CLUSTER_SLOTS - 1, fallback_ep.to_string(), 1)];
    }
    let mut node_ep: BTreeMap<u64, &str> = BTreeMap::new();
    for node in &topo.nodes {
        node_ep.insert(node.node_id, node.data_endpoint.as_str());
    }
    let mut owners: Vec<(u64, String)> = topo
        .nodes
        .iter()
        .map(|n| (n.node_id, n.data_endpoint.clone()))
        .collect();
    if !topo.shards.is_empty() {
        owners.sort_by_key(|(id, _)| *id);
    }
    let n = owners.len() as u16;
    let per = REDIS_CLUSTER_SLOTS / n;
    let mut out = Vec::with_capacity(owners.len());
    for (idx, (id, ep)) in owners.into_iter().enumerate() {
        let start = (idx as u16) * per;
        let end = if idx + 1 == n as usize {
            REDIS_CLUSTER_SLOTS - 1
        } else {
            start + per - 1
        };
        let resolved_ep = node_ep.get(&id).copied().unwrap_or(ep.as_str()).to_string();
        out.push((start, end, resolved_ep, id));
    }
    out
}

fn format_resp_scan_cursor(shard_id: u16, resume_key: &[u8]) -> String {
    let mut out = String::with_capacity(6 + resume_key.len() * 2);
    use std::fmt::Write as _;
    let _ = write!(&mut out, "{shard_id}:");
    for b in resume_key {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn parse_resp_scan_cursor(raw: &[u8], max_key: usize) -> Result<(u16, Vec<u8>), &'static str> {
    if raw == b"0" {
        return Ok((0, Vec::new()));
    }
    let s = std::str::from_utf8(raw).map_err(|_| "ERR invalid cursor")?;
    let (sid_str, hex_str) = s.split_once(':').ok_or("ERR invalid cursor")?;
    let sid = sid_str.parse::<u16>().map_err(|_| "ERR invalid cursor")?;
    if sid > crate::data_plane::MAX_SHARD_ID {
        return Err("ERR invalid cursor");
    }
    if hex_str.len() > max_key.saturating_mul(2) || hex_str.len() % 2 != 0 {
        return Err("ERR invalid cursor");
    }
    let bytes = hex_str.as_bytes();
    let mut key = Vec::with_capacity(bytes.len() / 2);
    let hex_val = |c: u8| -> Result<u8, &'static str> {
        match c {
            b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            b'A'..=b'F' => Ok(c - b'A' + 10),
            _ => Err("ERR invalid cursor"),
        }
    };
    let mut idx = 0;
    while idx < bytes.len() {
        let hi = hex_val(bytes[idx])?;
        let lo = hex_val(bytes[idx + 1])?;
        key.push((hi << 4) | lo);
        idx += 2;
    }
    Ok((sid, key))
}

fn parse_resp_value_type(raw: &[u8]) -> Option<ValueType> {
    let mut buf = [0u8; 32];
    match to_upper_cmd(raw, &mut buf) {
        b"STRING" | b"BYTES" => Some(ValueType::Bytes),
        b"INT64" => Some(ValueType::Int64),
        b"HASH" => Some(ValueType::Hash),
        b"LIST" => Some(ValueType::List),
        b"SET" => Some(ValueType::Set),
        b"ZSET" => Some(ValueType::ZSet),
        _ => None,
    }
}

/// Bounded iterative (non-recursive) Redis-style glob matcher supporting
/// `*`, `?`, `[...]` (with `^`/`!` negation and `a-z` ranges), and `\`.
fn glob_match_iterative(pattern: &[u8], text: &[u8]) -> bool {
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;
    while ti < text.len() {
        if pi < pattern.len() && pattern[pi] == b'*' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
            continue;
        }
        if pi < pattern.len() {
            if let Some((matched, next_pi)) = match_glob_atom(pattern, pi, text[ti]) {
                if matched {
                    pi = next_pi;
                    ti += 1;
                    continue;
                }
            } else {
                // Malformed bracket class fails closed.
                return false;
            }
        }
        if let Some(sp) = star_pi {
            star_ti += 1;
            ti = star_ti;
            pi = sp + 1;
        } else {
            return false;
        }
    }
    while pi < pattern.len() && pattern[pi] == b'*' {
        pi += 1;
    }
    pi == pattern.len()
}

fn match_glob_atom(pattern: &[u8], pi: usize, ch: u8) -> Option<(bool, usize)> {
    match pattern[pi] {
        b'?' => Some((true, pi + 1)),
        b'\\' => {
            let next = pattern.get(pi + 1)?;
            Some((*next == ch, pi + 2))
        }
        b'[' => {
            let mut j = pi + 1;
            if j >= pattern.len() {
                return None;
            }
            let negated = pattern[j] == b'^' || pattern[j] == b'!';
            if negated {
                j += 1;
            }
            let mut matched = false;
            let mut closed = false;
            while j < pattern.len() {
                if pattern[j] == b']' {
                    j += 1;
                    closed = true;
                    break;
                }
                let start_c = if pattern[j] == b'\\' && j + 1 < pattern.len() {
                    j += 1;
                    pattern[j]
                } else {
                    pattern[j]
                };
                if j + 2 < pattern.len() && pattern[j + 1] == b'-' && pattern[j + 2] != b']' {
                    let end_c = pattern[j + 2];
                    if ch >= start_c && ch <= end_c {
                        matched = true;
                    }
                    j += 3;
                } else {
                    if ch == start_c {
                        matched = true;
                    }
                    j += 1;
                }
            }
            if !closed {
                return None;
            }
            Some((if negated { !matched } else { matched }, j))
        }
        lit => Some((lit == ch, pi + 1)),
    }
}

async fn exec_shard_scan(
    shard_id: u16,
    query: crate::data_plane::ShardScanQuery,
    backend: &RespBackend,
    req_seq: &AtomicU64,
) -> Result<crate::data_plane::ShardScanPage, String> {
    let limits = crate::data_plane::CodecLimitsV2::default();
    match backend {
        RespBackend::Store { store, clock, .. } => {
            let now_ms = clock.now_ms();
            match store.try_scan_shard_at(shard_id, now_ms, query, limits).await {
                Ok(Ok(page)) => Ok(page),
                Ok(Err(e)) => Err(format!("ERR scan error: {e:?}")),
                Err(e) => Err(format!("ERR storage error: {e:?}")),
            }
        }
        RespBackend::Handler { handler, .. } => {
            let req_id = req_seq.fetch_add(1, Ordering::Relaxed);
            let resp = handler
                .handle_v2(RequestV2 {
                    request_id: req_id,
                    shard_id,
                    token: None,
                    payload: RequestPayloadV2::ShardScan(query),
                })
                .await;
            match (resp.status, resp.payload) {
                (Status::Ok, ResponsePayloadV2::ShardScan(page)) => Ok(page),
                (status, _) => Err(format!("ERR backend status: {status:?}")),
            }
        }
        RespBackend::Client { client, .. } => client
            .scan_shard(shard_id, query)
            .await
            .map_err(|e| format!("ERR proxy error: {e}")),
    }
}

async fn exec_scan_all(
    query: crate::data_plane::ShardScanQuery,
    backend: &RespBackend,
    req_seq: &AtomicU64,
) -> Result<crate::data_plane::ShardScanPage, String> {
    if let RespBackend::Client { client, .. } = backend {
        return client
            .scan(query)
            .await
            .map_err(|e| format!("ERR proxy error: {e}"));
    }
    if crate::data_plane::compute_effective_scan_range(
        &query.start_key,
        query.end_key.as_deref(),
        query.prefix.as_deref(),
    )
    .is_none()
    {
        return Ok(crate::data_plane::ShardScanPage {
            entries: Vec::new(),
            next_start_key: None,
        });
    }
    let mut pages = Vec::new();
    for shard_id in 0..crate::storage::LOGICAL_SHARD_COUNT {
        let page = exec_shard_scan(shard_id, query.clone(), backend, req_seq).await?;
        if !page.entries.is_empty() || page.next_start_key.is_some() {
            pages.push(page);
        }
    }
    let mut heap: std::collections::BinaryHeap<std::cmp::Reverse<(Vec<u8>, usize, usize)>> =
        std::collections::BinaryHeap::new();
    let mut earliest_cursor: Option<Vec<u8>> = None;
    let update_cursor = |cur: &mut Option<Vec<u8>>, cand: &[u8]| {
        if cur.as_deref().is_none_or(|c| cand < c) {
            *cur = Some(cand.to_vec());
        }
    };
    for (p_idx, page) in pages.iter().enumerate() {
        if let Some(first) = page.entries.first() {
            heap.push(std::cmp::Reverse((first.key.clone(), p_idx, 0)));
        } else if let Some(ref next) = page.next_start_key {
            update_cursor(&mut earliest_cursor, next);
        }
    }
    let limit = query.limit as usize;
    let mut entries = Vec::with_capacity(limit.min(256));
    let mut next_start_key = None;
    while let Some(std::cmp::Reverse((key, p_idx, e_idx))) = heap.pop() {
        if earliest_cursor
            .as_deref()
            .is_some_and(|c| c <= key.as_slice())
        {
            next_start_key = earliest_cursor.take();
            break;
        }
        if entries.len() == limit {
            next_start_key = Some(key);
            break;
        }
        entries.push(pages[p_idx].entries[e_idx].clone());
        let next_idx = e_idx + 1;
        if let Some(next_entry) = pages[p_idx].entries.get(next_idx) {
            heap.push(std::cmp::Reverse((
                next_entry.key.clone(),
                p_idx,
                next_idx,
            )));
        } else if let Some(ref next_cur) = pages[p_idx].next_start_key {
            update_cursor(&mut earliest_cursor, next_cur);
        }
    }
    if next_start_key.is_none() {
        next_start_key = earliest_cursor;
    }
    Ok(crate::data_plane::ShardScanPage {
        entries,
        next_start_key,
    })
}

/// Helper to parse a `ScoreBound` if needed by callers extending RESP range ops.
#[allow(dead_code)]
fn _unused_score_bound_ref(_: ScoreBound) {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::ROUTE_REDIRECT_FORMAT_VERSION;
    use async_trait::async_trait;
    use tokio::net::TcpStream;

    struct StaticJudge {
        local_shard: u16,
        remote_ep: String,
    }

    #[async_trait]
    impl ShardRouteJudge for StaticJudge {
        async fn resolve_shard(&self, shard_id: u16) -> RouteDecision {
            if shard_id == self.local_shard {
                RouteDecision::Local { route_epoch: 7 }
            } else {
                RouteDecision::Redirect(RouteRedirect {
                    format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                    route_epoch: 7,
                    leader_hint: Some(2),
                    endpoint_hint: Some(self.remote_ep.clone()),
                })
            }
        }
    }

    async fn read_available(stream: &mut TcpStream) -> String {
        let mut buf = vec![0u8; 64 * 1024];
        let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf))
            .await
            .expect("resp read timeout")
            .expect("resp read error");
        String::from_utf8(buf[..n].to_vec()).expect("utf8 resp")
    }

    fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
        let mut out = format!("*{}\r\n", parts.len()).into_bytes();
        for p in parts {
            out.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
            out.extend_from_slice(p);
            out.extend_from_slice(b"\r\n");
        }
        out
    }

    fn key_for_shard(target: u16) -> Vec<u8> {
        for i in 0..100_000u32 {
            let k = format!("resp-key-{i}").into_bytes();
            if shard_for_key(&k).as_u16() == target {
                return k;
            }
        }
        panic!("no key found for shard {target}");
    }

    #[tokio::test]
    async fn resp2_and_resp3_all_command_families_and_pipelining() {
        let store = ShardStore::spawn(16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = spawn_resp_gateway(
            listener,
            RespBackend::from_store(store.clone(), addr.to_string()),
            RespGatewayConfig::default(),
        )
        .unwrap();

        let mut s = TcpStream::connect(addr).await.unwrap();
        s.set_nodelay(true).unwrap();

        // Pipeline PING + COMMAND + HELLO 3 + SET + GET + INCR + INCRBY + DECR + DECRBY.
        let mut batch = Vec::new();
        batch.extend_from_slice(&resp_cmd(&[b"PING"]));
        batch.extend_from_slice(&resp_cmd(&[b"PING", b"hi"]));
        batch.extend_from_slice(&resp_cmd(&[b"COMMAND"]));
        batch.extend_from_slice(&resp_cmd(&[b"HELLO", b"3"]));
        batch.extend_from_slice(&resp_cmd(&[b"SET", b"k1", b"v1", b"NX", b"PX", b"60000"]));
        batch.extend_from_slice(&resp_cmd(&[b"SET", b"k1", b"v2", b"NX"]));
        batch.extend_from_slice(&resp_cmd(&[b"SET", b"k1", b"v3", b"XX", b"GET"]));
        batch.extend_from_slice(&resp_cmd(&[b"GET", b"k1"]));
        batch.extend_from_slice(&resp_cmd(&[b"PTTL", b"k1"]));
        batch.extend_from_slice(&resp_cmd(&[b"TTL", b"k1"]));
        batch.extend_from_slice(&resp_cmd(&[b"PERSIST", b"k1"]));
        batch.extend_from_slice(&resp_cmd(&[b"EXPIRE", b"k1", b"30"]));
        batch.extend_from_slice(&resp_cmd(&[b"PEXPIRE", b"k1", b"30000"]));
        batch.extend_from_slice(&resp_cmd(&[b"EXISTS", b"k1", b"missing"]));
        batch.extend_from_slice(&resp_cmd(&[b"TYPE", b"k1"]));
        batch.extend_from_slice(&resp_cmd(&[b"INCR", b"ctr"]));
        batch.extend_from_slice(&resp_cmd(&[b"INCRBY", b"ctr", b"9"]));
        batch.extend_from_slice(&resp_cmd(&[b"DECR", b"ctr"]));
        batch.extend_from_slice(&resp_cmd(&[b"DECRBY", b"ctr", b"4"]));
        s.write_all(&batch).await.unwrap();
        let resp = read_available(&mut s).await;
        assert!(resp.contains("+PONG\r\n"));
        assert!(resp.contains("$2\r\nhi\r\n"));
        assert!(resp.contains("*0\r\n"));
        assert!(resp.contains("%7\r\n$6\r\nserver\r\n$6\r\nhomekv\r\n"));
        assert!(resp.contains("+OK\r\n_\r\n$2\r\nv1\r\n$2\r\nv3\r\n"));
        assert!(resp.contains(":1\r\n+string\r\n:1\r\n:10\r\n:9\r\n:5\r\n"));

        // MSET / MGET / DEL
        let mut sbatch = Vec::new();
        sbatch.extend_from_slice(&resp_cmd(&[b"MSET", b"mk1", b"mv1", b"mk2", b"mv2"]));
        sbatch.extend_from_slice(&resp_cmd(&[b"MGET", b"mk1", b"mk2", b"mk3"]));
        sbatch.extend_from_slice(&resp_cmd(&[b"DEL", b"mk1", b"mk3"]));
        s.write_all(&sbatch).await.unwrap();
        let resp = read_available(&mut s).await;
        assert_eq!(resp, "+OK\r\n*3\r\n$3\r\nmv1\r\n$3\r\nmv2\r\n_\r\n:1\r\n");

        // Hash / List / Set / ZSet / Cluster / Role in RESP3
        let mut cbatch = Vec::new();
        cbatch.extend_from_slice(&resp_cmd(&[b"HSET", b"h", b"f1", b"a", b"f2", b"b"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"HGET", b"h", b"f1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"HMGET", b"h", b"f1", b"nope"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"HLEN", b"h"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"HEXISTS", b"h", b"f1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"HINCRBY", b"h", b"n", b"7"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"HGETALL", b"h"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"HDEL", b"h", b"f2"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"RPUSH", b"l", b"b", b"c"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"LPUSH", b"l", b"a"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"LINDEX", b"l", b"1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"LRANGE", b"l", b"0", b"-1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"LLEN", b"l"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"LPOP", b"l"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"RPOP", b"l", b"1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"SADD", b"s", b"x", b"y", b"x"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"SISMEMBER", b"s", b"x"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"SMEMBERS", b"s"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"SCARD", b"s"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"SREM", b"s", b"y"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ZADD", b"z", b"1.5", b"m1", b"3", b"m2"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ZINCRBY", b"z", b"1", b"m1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ZSCORE", b"z", b"m1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ZRANK", b"z", b"m1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ZREVRANK", b"z", b"m1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ZRANGE", b"z", b"0", b"-1", b"WITHSCORES"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ZREVRANGE", b"z", b"0", b"-1"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ZCARD", b"z"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ZREM", b"z", b"m2"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"CLUSTER", b"INFO"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"CLUSTER", b"SLOTS"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"CLUSTER", b"SHARDS"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"ROLE"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"HELLO", b"2"]));
        cbatch.extend_from_slice(&resp_cmd(&[b"QUIT"]));
        s.write_all(&cbatch).await.unwrap();
        let resp = read_available(&mut s).await;
        assert!(resp.contains(":2\r\n$1\r\na\r\n*2\r\n$1\r\na\r\n_\r\n:2\r\n#t\r\n:7\r\n%3\r\n"));
        assert!(resp.contains("~2\r\n$1\r\nx\r\n$1\r\ny\r\n"));
        assert!(resp.contains(",2.5\r\n,2.5\r\n:0\r\n:1\r\n"));
        assert!(resp.contains("cluster_state:ok"));
        assert!(resp.contains("$6\r\nmaster\r\n:0\r\n*0\r\n"));
        assert!(resp.contains("*14\r\n$6\r\nserver\r\n$6\r\nhomekv\r\n"));
        assert!(resp.ends_with("+OK\r\n"));

        handle.shutdown().await;
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn resp_auth_and_rbac_enforced_fail_closed() {
        let ro_tok = "resp-readonly-token-0123456789";
        let rw_tok = "resp-readwrite-token-987654321";
        let bad_tok = "resp-invalid-token-00000000000";
        let auth = Arc::new(
            AuthConfig::parse_str(&format!(
                "token:readonly:{ro_tok}\ntoken:readwrite:{rw_tok}\n"
            ))
            .unwrap(),
        );
        let store = ShardStore::spawn(4);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = spawn_resp_gateway(
            listener,
            RespBackend::from_store(store.clone(), addr.to_string()),
            RespGatewayConfig {
                auth_config: Some(auth),
                require_auth: true,
                ..RespGatewayConfig::default()
            },
        )
        .unwrap();

        let mut s = TcpStream::connect(addr).await.unwrap();
        // Unauth PING ok, GET denied with NOAUTH.
        s.write_all(&resp_cmd(&[b"PING"])).await.unwrap();
        assert_eq!(read_available(&mut s).await, "+PONG\r\n");
        s.write_all(&resp_cmd(&[b"GET", b"k"])).await.unwrap();
        assert!(read_available(&mut s).await.starts_with("-NOAUTH"));

        // HELLO 3 with bad AUTH fails closed without leaking secret.
        s.write_all(&resp_cmd(&[b"HELLO", b"3", b"AUTH", b"default", bad_tok.as_bytes()]))
            .await
            .unwrap();
        let bad_resp = read_available(&mut s).await;
        assert!(bad_resp.starts_with("-WRONGPASS"));
        assert!(!bad_resp.contains(bad_tok));

        // ReadOnly token allows GET, denies SET with NOPERM.
        s.write_all(&resp_cmd(&[b"AUTH", ro_tok.as_bytes()])).await.unwrap();
        assert_eq!(read_available(&mut s).await, "+OK\r\n");
        s.write_all(&resp_cmd(&[b"GET", b"k"])).await.unwrap();
        assert_eq!(read_available(&mut s).await, "$-1\r\n");
        s.write_all(&resp_cmd(&[b"SET", b"k", b"v"])).await.unwrap();
        assert!(read_available(&mut s).await.starts_with("-NOPERM"));

        // Bad re-AUTH clears prior ReadOnly session role (no fallback).
        s.write_all(&resp_cmd(&[b"AUTH", bad_tok.as_bytes()])).await.unwrap();
        assert!(read_available(&mut s).await.starts_with("-WRONGPASS"));
        s.write_all(&resp_cmd(&[b"GET", b"k"])).await.unwrap();
        assert!(read_available(&mut s).await.starts_with("-NOAUTH"));

        // ReadWrite token allows SET & GET.
        s.write_all(&resp_cmd(&[b"AUTH", b"default", rw_tok.as_bytes()]))
            .await
            .unwrap();
        assert_eq!(read_available(&mut s).await, "+OK\r\n");
        s.write_all(&resp_cmd(&[b"SET", b"k", b"val"])).await.unwrap();
        assert_eq!(read_available(&mut s).await, "+OK\r\n");

        handle.shutdown().await;
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn resp_cluster_moved_crossslot_and_framing_caps() {
        let engine = crate::single_node::SingleNodeEngine::start_default();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let backend = RespBackend::from_handler(engine.handler().clone(), addr.to_string())
            .with_route_judge(Arc::new(StaticJudge {
                local_shard: 0,
                remote_ep: "10.0.0.2:6379".to_string(),
            }));
        let handle = spawn_resp_gateway(
            listener,
            backend,
            RespGatewayConfig {
                mode: RespMode::Cluster,
                max_args: 8,
                max_bulk_bytes: 32,
                ..RespGatewayConfig::default()
            },
        )
        .unwrap();

        let local_k = key_for_shard(0);
        let remote_k = key_for_shard(1);
        let mut s = TcpStream::connect(addr).await.unwrap();

        // Local shard succeeds.
        s.write_all(&resp_cmd(&[b"SET", &local_k, b"ok"])).await.unwrap();
        assert_eq!(read_available(&mut s).await, "+OK\r\n");

        // Remote shard returns -MOVED <slot> 10.0.0.2:6379.
        s.write_all(&resp_cmd(&[b"GET", &remote_k])).await.unwrap();
        let moved = read_available(&mut s).await;
        let expected_slot = crc16_slot(&remote_k);
        assert_eq!(moved, format!("-MOVED {expected_slot} 10.0.0.2:6379\r\n"));

        // Cross-shard MGET and MSET emit -CROSSSLOT.
        s.write_all(&resp_cmd(&[b"MGET", &local_k, &remote_k]))
            .await
            .unwrap();
        assert!(read_available(&mut s).await.starts_with("-CROSSSLOT"));
        s.write_all(&resp_cmd(&[b"MSET", &local_k, b"a", &remote_k, b"b"]))
            .await
            .unwrap();
        assert!(read_available(&mut s).await.starts_with("-CROSSSLOT"));

        // Oversized bulk payload fails closed with protocol error.
        let big = vec![b'x'; 64];
        s.write_all(&resp_cmd(&[b"SET", b"k", &big])).await.unwrap();
        assert!(read_available(&mut s).await.starts_with("-ERR Protocol error:"));

        handle.shutdown().await;
        engine.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn resp_inline_commands_and_crc16_hash_tags() {
        assert_eq!(crc16_slot(b"{user:42}:a"), crc16_slot(b"{user:42}:b"));
        assert_ne!(crc16_slot(b"{user:1}:a"), crc16_slot(b"{user:2}:a"));

        let store = ShardStore::spawn(4);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = spawn_resp_gateway(
            listener,
            RespBackend::from_store(store.clone(), addr.to_string()),
            RespGatewayConfig::default(),
        )
        .unwrap();

        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(b"PING\r\nSET foo bar\r\nGET foo\r\n")
            .await
            .unwrap();
        assert_eq!(read_available(&mut s).await, "+PONG\r\n+OK\r\n$3\r\nbar\r\n");

        handle.shutdown().await;
        store.shutdown().await.unwrap();
    }
}
