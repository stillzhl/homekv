use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use homekv::client::{
    ClientConfig, ClientError, HomeKvClient, HomeKvClientMetricsSnapshot, IdempotencyMode,
    RedirectApplyOutcome, RetryPolicy, ShardRouteCache, SimClientTransport, SimFault,
    SimFaultProfile,
};
use homekv::data_model::{
    Clock, DataCommand, DataError, DataResponse, DataValue, IdempotencyToken, MutationResult,
    SetCondition, SimClock, SystemClock, TotalF64, TtlSpec, ZAddOptions,
};
use homekv::data_plane::{
    decode_prefix_versioned, decode_request_v2, decode_response_v2, CodecLimitsV2, Request,
    RequestPayloadV2, RequestV2, ResponsePayloadV2, Status, TopologyNodeInfo, TopologyShardInfo,
    TopologySnapshot, FRAME_PREFIX_LEN,
};
use homekv::data_plane_adapter::ShardRequestHandler;
use homekv::data_plane_runtime::{
    serve_listener_v2_with_metrics, DataPlaneV2Metrics, HandlerResponse, HandlerResponseV2,
    RequestHandlerV2, RuntimeLimits,
};
use homekv::placement_node::{DataPlaneV2ServerHandle, PlacementNode, PlacementNodeConfig};
use homekv::raft::RaftNodeId;
use homekv::raft_data_plane::PlacementNodeDataPlaneHandler;
use homekv::routing::{RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};
use homekv::storage::{shard_for_key, ShardStore, LOGICAL_SHARD_COUNT};
use openraft::ServerState;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct ProbeDir {
    path: PathBuf,
}

impl ProbeDir {
    fn new(label: &str) -> Self {
        let id = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "homekv-nomos-client-sdk-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create client_sdk probe dir");
        Self { path }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

#[derive(Clone)]
struct ClientSdkRow {
    transport: &'static str,
    scenario: &'static str,
    status: &'static str,
    in_flight_at_rest: usize,
    pipelined_concurrent_ok: bool,
    cancelled_mid_flight: bool,
    sibling_after_cancel_ok: bool,
    no_reconnect_on_cancel: bool,
    coalesced_topology_ok: bool,
    topology_refreshes: u64,
    nonvoter_redirect_converged: bool,
    follower_redirect_converged: bool,
    redirects_received: u64,
    epoch_regressed: bool,
    stale_redirect_rejected: bool,
    token_reused_identical: bool,
    dedup_hits: u64,
    double_applied: bool,
    ambiguous_fail_closed: bool,
    ambiguous_retries: u64,
    safe_read_write_retried: bool,
    wrong_type_fast_fail: bool,
    wrong_shard_fast_fail: bool,
    domain_errors_received: u64,
    retries_transport: u64,
    retries_total: u64,
    tokens_minted: u64,
    purity_audit_ok: bool,
    dst_replay_parity: bool,
    churn_verified: bool,
    metrics_series_count: u64,
    metrics_json_key_count: u64,
    metrics_keys_match: bool,
}

impl ClientSdkRow {
    fn to_edn(&self) -> String {
        format!(
            "{{:transport {} :scenario {} :status {} :in-flight-at-rest {} \
             :pipelined-concurrent-ok {} :cancelled-mid-flight {} \
             :sibling-after-cancel-ok {} :no-reconnect-on-cancel {} \
             :coalesced-topology-ok {} :topology-refreshes {} \
             :nonvoter-redirect-converged {} :follower-redirect-converged {} \
             :redirects-received {} :epoch-regressed {} :stale-redirect-rejected {} \
             :token-reused-identical {} :dedup-hits {} :double-applied {} \
             :ambiguous-fail-closed {} :ambiguous-retries {} \
             :safe-read-write-retried {} :wrong-type-fast-fail {} \
             :wrong-shard-fast-fail {} :domain-errors-received {} \
             :retries-transport {} :retries-total {} :tokens-minted {} \
             :purity-audit-ok {} :dst-replay-parity {} :churn-verified {} \
             :metrics-series-count {} :metrics-json-key-count {} \
             :metrics-keys-match {}}}",
            edn_str(self.transport),
            edn_str(self.scenario),
            edn_str(self.status),
            self.in_flight_at_rest,
            self.pipelined_concurrent_ok,
            self.cancelled_mid_flight,
            self.sibling_after_cancel_ok,
            self.no_reconnect_on_cancel,
            self.coalesced_topology_ok,
            self.topology_refreshes,
            self.nonvoter_redirect_converged,
            self.follower_redirect_converged,
            self.redirects_received,
            self.epoch_regressed,
            self.stale_redirect_rejected,
            self.token_reused_identical,
            self.dedup_hits,
            self.double_applied,
            self.ambiguous_fail_closed,
            self.ambiguous_retries,
            self.safe_read_write_retried,
            self.wrong_type_fast_fail,
            self.wrong_shard_fast_fail,
            self.domain_errors_received,
            self.retries_transport,
            self.retries_total,
            self.tokens_minted,
            self.purity_audit_ok,
            self.dst_replay_parity,
            self.churn_verified,
            self.metrics_series_count,
            self.metrics_json_key_count,
            self.metrics_keys_match,
        )
    }
}

fn edn_str(s: &str) -> String {
    let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn key_for_shard(target: u16, prefix: &str) -> Vec<u8> {
    (0..1_000_000u32)
        .map(|i| format!("{prefix}-{i}").into_bytes())
        .find(|key| shard_for_key(key).as_u16() == target)
        .expect("find key for shard")
}

fn baseline_client_metric_names() -> Vec<&'static str> {
    HomeKvClientMetricsSnapshot::default()
        .series()
        .iter()
        .map(|(k, _)| *k)
        .collect()
}

fn check_client_metrics_series(
    snap: &HomeKvClientMetricsSnapshot,
    baseline: &[&'static str],
) -> (u64, u64, bool) {
    let series = snap.series();
    let series_count = series.len() as u64;
    let names: Vec<&'static str> = series.iter().map(|(k, _)| *k).collect();
    let series_set: BTreeSet<&str> = names.iter().copied().collect();
    let json = serde_json::to_value(snap).expect("serialize HomeKvClientMetricsSnapshot");
    let obj = json
        .as_object()
        .expect("HomeKvClientMetricsSnapshot JSON object");
    let json_key_count = obj.len() as u64;
    let json_set: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    let values_match = series
        .iter()
        .all(|(k, v)| obj.get(*k).and_then(|x| x.as_u64()) == Some(*v));
    let keys_match = names.as_slice() == baseline
        && series_set == json_set
        && series_set.len() == HomeKvClientMetricsSnapshot::SERIES_COUNT
        && values_match;
    (series_count, json_key_count, keys_match)
}

async fn wait_for<F, Fut, T>(mut f: F, timeout_dur: Duration, what: &str) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + timeout_dur;
    loop {
        if let Some(val) = f().await {
            return val;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn start_placement_node(tag: &str, shards: Vec<u16>) -> (ProbeDir, PlacementNode) {
    let root = ProbeDir::new(tag);
    let node = PlacementNode::start(PlacementNodeConfig {
        node_ids: vec![1, 2, 3, 4],
        catalog_voters: [1, 2, 3],
        data_dir: root.path.clone(),
        cluster_id: *b"homekv-m9-t3-sdk",
        shards,
        drive_interval: Duration::from_secs(30),
        reconcile_interval: Duration::from_secs(30),
        heartbeat_ms: 50,
        election_min_ms: 150,
        election_max_ms: 300,
        ..PlacementNodeConfig::default()
    })
    .await
    .expect("start PlacementNode");
    (root, node)
}

async fn wait_shard_leader(node: &PlacementNode, shard_id: u16) -> RaftNodeId {
    let state = node.committed_state().await.expect("committed catalog");
    let voters = state.placements[&shard_id].voters;
    wait_for(
        || async {
            for id in voters {
                let Some(raft) = node.group_raft(shard_id, id) else {
                    continue;
                };
                if raft.metrics().borrow().state == ServerState::Leader
                    && raft.ensure_linearizable().await.is_ok()
                {
                    return Some(id);
                }
            }
            None
        },
        Duration::from_secs(15),
        "placement shard leader",
    )
    .await
}

struct TcpServerTask {
    addr: String,
    task: JoinHandle<()>,
}

impl TcpServerTask {
    async fn start<H: RequestHandlerV2>(handler: Arc<H>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind tcp v2 listener");
        let addr = listener.local_addr().expect("listener addr").to_string();
        let metrics = Arc::new(DataPlaneV2Metrics::default());
        let task = tokio::spawn(async move {
            let _ = serve_listener_v2_with_metrics(
                listener,
                handler,
                CodecLimitsV2::default(),
                RuntimeLimits::default(),
                metrics,
            )
            .await;
        });
        Self { addr, task }
    }

    fn shutdown(self) {
        self.task.abort();
    }
}

struct ProxyLinkControl {
    closed: AtomicBool,
    notify: Notify,
}

impl ProxyLinkControl {
    fn new() -> Self {
        Self {
            closed: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    fn close(&self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.notify.notify_waiters();
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    async fn wait_closed(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_closed() {
                return;
            }
            notified.await;
        }
    }
}

async fn read_exact_or_eof<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
) -> std::io::Result<bool> {
    if buf.is_empty() {
        return Ok(true);
    }
    let first = reader.read(&mut buf[..1]).await?;
    if first == 0 {
        return Ok(false);
    }
    reader.read_exact(&mut buf[1..]).await?;
    Ok(true)
}

/// Real TCP loopback proxy on `127.0.0.1` that forwards v2 frames to `upstream_addr`
/// and drops complete response frames *after* upstream execution when armed.
struct TcpLoopbackDropProxy {
    addr: String,
    drop_next_data_responses: Arc<AtomicUsize>,
    accept_task: JoinHandle<()>,
    child_tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl TcpLoopbackDropProxy {
    async fn start(upstream_addr: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind tcp drop proxy");
        let addr = listener.local_addr().expect("proxy addr").to_string();
        let drop_next_data_responses = Arc::new(AtomicUsize::new(0));
        let drop_flag = drop_next_data_responses.clone();
        let child_tasks = Arc::new(Mutex::new(Vec::new()));
        let child_tasks_ref = child_tasks.clone();

        let accept_task = tokio::spawn(async move {
            let limits = CodecLimitsV2::default();
            while let Ok((client_stream, _)) = listener.accept().await {
                let _ = client_stream.set_nodelay(true);
                let Ok(upstream_stream) = TcpStream::connect(&upstream_addr).await else {
                    continue;
                };
                let _ = upstream_stream.set_nodelay(true);

                let (mut c_read, mut c_write) = client_stream.into_split();
                let (mut u_read, mut u_write) = upstream_stream.into_split();
                let ctrl = Arc::new(ProxyLinkControl::new());
                let inflight_data = Arc::new(Mutex::new(BTreeMap::<u64, bool>::new()));

                let ctrl_req = ctrl.clone();
                let inflight_req = inflight_data.clone();
                let req_task = tokio::spawn(async move {
                    loop {
                        let mut prefix = [0u8; FRAME_PREFIX_LEN];
                        let got = tokio::select! {
                            biased;
                            _ = ctrl_req.wait_closed() => break,
                            res = read_exact_or_eof(&mut c_read, &mut prefix) => match res {
                                Ok(true) => true,
                                _ => break,
                            }
                        };
                        let _ = got;
                        let Ok(decoded) = decode_prefix_versioned(&prefix, limits.base) else {
                            break;
                        };
                        let Some(total) =
                            FRAME_PREFIX_LEN.checked_add(decoded.payload_len as usize)
                        else {
                            break;
                        };
                        let mut frame = Vec::with_capacity(total);
                        frame.extend_from_slice(&prefix);
                        frame.resize(total, 0);
                        let body_ok = tokio::select! {
                            biased;
                            _ = ctrl_req.wait_closed() => break,
                            res = c_read.read_exact(&mut frame[FRAME_PREFIX_LEN..]) => res.is_ok(),
                        };
                        if !body_ok {
                            break;
                        }
                        if let Ok(req) = decode_request_v2(&frame, limits) {
                            let is_data = matches!(req.payload, RequestPayloadV2::Data(_));
                            inflight_req
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .insert(req.request_id, is_data);
                        }
                        if u_write.write_all(&frame).await.is_err() {
                            break;
                        }
                        if u_write.flush().await.is_err() {
                            break;
                        }
                    }
                    ctrl_req.close();
                    let _ = u_write.shutdown().await;
                });

                let ctrl_resp = ctrl;
                let inflight_resp = inflight_data;
                let drop_resp = drop_flag.clone();
                let resp_task = tokio::spawn(async move {
                    loop {
                        let mut prefix = [0u8; FRAME_PREFIX_LEN];
                        let got = tokio::select! {
                            biased;
                            _ = ctrl_resp.wait_closed() => break,
                            res = read_exact_or_eof(&mut u_read, &mut prefix) => match res {
                                Ok(true) => true,
                                _ => break,
                            }
                        };
                        let _ = got;
                        let Ok(decoded) = decode_prefix_versioned(&prefix, limits.base) else {
                            break;
                        };
                        let Some(total) =
                            FRAME_PREFIX_LEN.checked_add(decoded.payload_len as usize)
                        else {
                            break;
                        };
                        let mut frame = Vec::with_capacity(total);
                        frame.extend_from_slice(&prefix);
                        frame.resize(total, 0);
                        let body_ok = tokio::select! {
                            biased;
                            _ = ctrl_resp.wait_closed() => break,
                            res = u_read.read_exact(&mut frame[FRAME_PREFIX_LEN..]) => res.is_ok(),
                        };
                        if !body_ok {
                            break;
                        }
                        let is_data = match decode_response_v2(&frame, limits) {
                            Ok(resp) => {
                                let is_topo =
                                    matches!(resp.payload, ResponsePayloadV2::Topology(_));
                                inflight_resp
                                    .lock()
                                    .unwrap_or_else(|e| e.into_inner())
                                    .remove(&resp.request_id)
                                    .unwrap_or(!is_topo)
                            }
                            Err(_) => true,
                        };
                        if is_data
                            && drop_resp
                                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                                    v.checked_sub(1)
                                })
                                .is_ok()
                        {
                            // Server already committed & sent the complete response; drop it and reset TCP link.
                            ctrl_resp.close();
                            let _ = c_write.shutdown().await;
                            break;
                        }
                        if c_write.write_all(&frame).await.is_err() {
                            break;
                        }
                        if c_write.flush().await.is_err() {
                            break;
                        }
                    }
                    ctrl_resp.close();
                    let _ = c_write.shutdown().await;
                });

                let mut guard = child_tasks_ref.lock().unwrap_or_else(|e| e.into_inner());
                guard.push(req_task);
                guard.push(resp_task);
            }
        });

        Self {
            addr,
            drop_next_data_responses,
            accept_task,
            child_tasks,
        }
    }

    fn queue_drop_data_response(&self, count: usize) {
        self.drop_next_data_responses
            .fetch_add(count, Ordering::SeqCst);
    }

    fn shutdown(self) {
        self.accept_task.abort();
        let guard = self.child_tasks.lock().unwrap_or_else(|e| e.into_inner());
        for t in guard.iter() {
            t.abort();
        }
    }
}

struct CancelGateHandler {
    inner: Arc<PlacementNodeDataPlaneHandler>,
    gate_key: Vec<u8>,
    slow_started_tx: mpsc::Sender<()>,
    slow_release: Arc<Notify>,
    fast_completed: Arc<AtomicUsize>,
    expected_fast: usize,
    gate_started_tx: mpsc::Sender<()>,
    gate_release: Arc<Notify>,
    gate_released: Arc<AtomicBool>,
}

#[async_trait]
impl RequestHandlerV2 for CancelGateHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        if let RequestPayloadV2::Data(op) = &request.payload {
            let key = op.key();
            if key == self.gate_key.as_slice() {
                let _ = self.gate_started_tx.send(()).await;
                loop {
                    let notified = self.gate_release.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self.gate_released.load(Ordering::Acquire) {
                        break;
                    }
                    notified.await;
                }
            } else if key.starts_with(b"pipe-slow-") {
                let _ = self.slow_started_tx.send(()).await;
                loop {
                    let notified = self.slow_release.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if self.fast_completed.load(Ordering::Acquire) >= self.expected_fast {
                        break;
                    }
                    notified.await;
                }
            } else if key.starts_with(b"pipe-fast-") {
                let resp = self.inner.handle_v2(request).await;
                let done = self.fast_completed.fetch_add(1, Ordering::AcqRel) + 1;
                if done >= self.expected_fast {
                    self.slow_release.notify_waiters();
                }
                return resp;
            }
        }
        self.inner.handle_v2(request).await
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.inner.handle_v1(request).await
    }
}

struct NoTopologyHandler {
    inner: Arc<PlacementNodeDataPlaneHandler>,
}

#[async_trait]
impl RequestHandlerV2 for NoTopologyHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        if matches!(request.payload, RequestPayloadV2::TopologyQuery { .. }) {
            return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
        }
        self.inner.handle_v2(request).await
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.inner.handle_v1(request).await
    }
}

struct Epoch3StaleRedirectHandler {
    inner: Arc<PlacementNodeDataPlaneHandler>,
    leader_id: RaftNodeId,
    leader_ep: String,
    stale_redirect: RouteRedirect,
    inject_once: AtomicBool,
}

#[async_trait]
impl RequestHandlerV2 for Epoch3StaleRedirectHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        match &request.payload {
            RequestPayloadV2::TopologyQuery { .. } => {
                let resp = self.inner.handle_v2(request).await;
                match (resp.status, resp.payload) {
                    (Status::Ok, ResponsePayloadV2::Topology(mut snap)) => {
                        snap.placement_epoch = 3;
                        for node in &mut snap.nodes {
                            if node.node_id == self.leader_id {
                                node.data_endpoint = self.leader_ep.clone();
                            }
                        }
                        for shard in &mut snap.shards {
                            shard.epoch = 3;
                        }
                        HandlerResponseV2::ok_topology(snap)
                    }
                    (status, payload) => HandlerResponseV2 { status, payload },
                }
            }
            RequestPayloadV2::Data(_) => {
                if self.inject_once.swap(false, Ordering::SeqCst) {
                    return HandlerResponseV2::redirect(self.stale_redirect.clone());
                }
                self.inner.handle_v2(request).await
            }
            #[allow(unreachable_patterns)]
            _ => self.inner.handle_v2(request).await,
        }
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.inner.handle_v1(request).await
    }
}

struct TokenRecorderHandler {
    inner: Arc<PlacementNodeDataPlaneHandler>,
    recorded: Arc<Mutex<Vec<(u64, Option<IdempotencyToken>)>>>,
}

#[async_trait]
impl RequestHandlerV2 for TokenRecorderHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        if matches!(request.payload, RequestPayloadV2::Data(_)) {
            self.recorded
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((request.request_id, request.token));
        }
        self.inner.handle_v2(request).await
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.inner.handle_v1(request).await
    }
}

struct WrongShardMutatorHandler {
    inner: Arc<PlacementNodeDataPlaneHandler>,
    force_wrong_shard_key: Vec<u8>,
}

#[async_trait]
impl RequestHandlerV2 for WrongShardMutatorHandler {
    async fn handle_v2(&self, mut request: RequestV2) -> HandlerResponseV2 {
        if let RequestPayloadV2::Data(op) = &request.payload {
            if op.key() == self.force_wrong_shard_key.as_slice() {
                request.shard_id = (request.shard_id + 1) % LOGICAL_SHARD_COUNT;
            }
        }
        self.inner.handle_v2(request).await
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.inner.handle_v1(request).await
    }
}

fn strip_rust_comments_and_tests(src: &str) -> String {
    let bytes = src.as_bytes();
    let mut out = String::with_capacity(src.len());
    let mut i = 0usize;
    let mut in_line_comment = false;
    let mut block_comment_depth = 0usize;
    let mut in_string = false;
    let mut in_char = false;
    let mut raw_hashes: Option<usize> = None;

    while i < bytes.len() {
        let ch = bytes[i] as char;
        let next = bytes.get(i + 1).copied().map(char::from);

        if in_line_comment {
            if ch == '\n' {
                in_line_comment = false;
                out.push('\n');
            } else {
                out.push(' ');
            }
            i += 1;
            continue;
        }
        if block_comment_depth > 0 {
            if ch == '/' && next == Some('*') {
                block_comment_depth += 1;
                out.push_str("  ");
                i += 2;
                continue;
            }
            if ch == '*' && next == Some('/') {
                block_comment_depth -= 1;
                out.push_str("  ");
                i += 2;
                continue;
            }
            out.push(if ch == '\n' { '\n' } else { ' ' });
            i += 1;
            continue;
        }
        if let Some(hashes) = raw_hashes {
            out.push(ch);
            if ch == '"' {
                let mut matched = 0usize;
                while matched < hashes && bytes.get(i + 1 + matched) == Some(&b'#') {
                    out.push('#');
                    matched += 1;
                }
                if matched == hashes {
                    raw_hashes = None;
                    i += 1 + matched;
                    continue;
                }
            }
            i += 1;
            continue;
        }
        if in_string {
            out.push(ch);
            if ch == '\\' && i + 1 < bytes.len() {
                out.push(bytes[i + 1] as char);
                i += 2;
                continue;
            }
            if ch == '"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if in_char {
            out.push(ch);
            if ch == '\\' && i + 1 < bytes.len() {
                out.push(bytes[i + 1] as char);
                i += 2;
                continue;
            }
            if ch == '\'' {
                in_char = false;
            }
            i += 1;
            continue;
        }

        if ch == '/' && next == Some('/') {
            in_line_comment = true;
            out.push_str("  ");
            i += 2;
            continue;
        }
        if ch == '/' && next == Some('*') {
            block_comment_depth = 1;
            out.push_str("  ");
            i += 2;
            continue;
        }
        if ch == 'r' && (next == Some('"') || next == Some('#')) {
            let mut j = i + 1;
            while bytes.get(j) == Some(&b'#') {
                j += 1;
            }
            if bytes.get(j) == Some(&b'"') {
                let hashes = j - (i + 1);
                for k in i..=j {
                    out.push(bytes[k] as char);
                }
                raw_hashes = Some(hashes);
                i = j + 1;
                continue;
            }
        }
        if ch == '"' {
            in_string = true;
            out.push(ch);
            i += 1;
            continue;
        }
        if ch == '\'' {
            // Distinguish char literals ('a', '\n') from lifetimes ('a).
            if bytes.get(i + 1) == Some(&b'\\')
                || (bytes.get(i + 2) == Some(&b'\'') && bytes.get(i + 1) != Some(&b'\''))
            {
                in_char = true;
            }
            out.push(ch);
            i += 1;
            continue;
        }
        out.push(ch);
        i += 1;
    }

    if let Some(cfg_pos) = out.find("#[cfg(test)]") {
        out.truncate(cfg_pos);
    }
    out
}

fn find_matching_brace(code: &str, open_brace_idx: usize) -> Option<usize> {
    let bytes = code.as_bytes();
    let mut i = open_brace_idx + 1;
    let mut depth = 1usize;
    let mut in_string = false;
    let mut in_char = false;

    while i < bytes.len() {
        let ch = bytes[i] as char;
        if in_string {
            if ch == '\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if ch == '"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if in_char {
            if ch == '\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if ch == '\'' {
                in_char = false;
            }
            i += 1;
            continue;
        }
        match ch {
            '"' => in_string = true,
            '\'' => {
                if bytes.get(i + 1) == Some(&b'\\')
                    || (bytes.get(i + 2) == Some(&b'\'') && bytes.get(i + 1) != Some(&b'\''))
                {
                    in_char = true;
                }
            }
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn audit_client_src_purity() -> bool {
    let src_path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/client.rs");
    let Ok(raw_src) = fs::read_to_string(&src_path) else {
        return false;
    };
    let clean = strip_rust_comments_and_tests(&raw_src);
    let tcp_marker = "impl ClientTransport for TcpClientTransport";
    let Some(tcp_start) = clean.find(tcp_marker) else {
        return false;
    };
    let Some(rel_open) = clean[tcp_start..].find('{') else {
        return false;
    };
    let open_idx = tcp_start + rel_open;
    let Some(close_idx) = find_matching_brace(&clean, open_idx) else {
        return false;
    };
    let tcp_block = &clean[tcp_start..=close_idx];
    let non_tcp_src = format!("{}\n{}", &clean[..tcp_start], &clean[close_idx + 1..]);
    let compact: String = non_tcp_src.chars().filter(|c| !c.is_whitespace()).collect();

    if !tcp_block.contains("tokio::net::TcpStream")
        || !tcp_block.contains("tokio::time::sleep")
        || !tcp_block.contains("set_nodelay(true)")
    {
        return false;
    }

    for forbidden in [
        "SystemTime::now",
        "Instant::now",
        "std::time::SystemTime",
        "std::time::Instant",
        "thread_rng",
        "rand::random",
        "tokio::time",
        "tokio::net::TcpStream",
        "HashMap",
        "HashSet",
        "openraft",
        "raft_storage",
        "raft_network",
        "raft_transport",
        "group_runtime",
        "group_transport",
        "group_registry",
        "honey_bees",
    ] {
        if non_tcp_src.contains(forbidden) || compact.contains(forbidden) {
            return false;
        }
    }
    true
}

fn full_sim_topology(
    cluster_id: [u8; 16],
    epoch: u64,
    endpoints: &[(u64, &str)],
) -> TopologySnapshot {
    let nodes = endpoints
        .iter()
        .map(|(id, ep)| TopologyNodeInfo {
            node_id: *id,
            data_endpoint: (*ep).to_string(),
            failure_domain: format!("fd-{id}"),
        })
        .collect();
    let voters = match endpoints {
        [(a, _), (b, _), (c, _), ..] => [*a, *b, *c],
        [(a, _), (b, _)] => [*a, *b, *b],
        [(a, _)] => [*a, *a, *a],
        [] => [1, 1, 1],
    };
    let leader = voters[0];
    let shards = (0..LOGICAL_SHARD_COUNT)
        .map(|shard_id| TopologyShardInfo {
            shard_id,
            voters,
            desired_leader: leader,
            leader_hint: Some(leader),
            epoch,
        })
        .collect();
    TopologySnapshot {
        cluster_id,
        placement_epoch: epoch,
        nodes,
        shards,
    }
}

async fn run_dst_workload(
    seed: u64,
) -> (
    Vec<Result<DataResponse, ClientError>>,
    HomeKvClientMetricsSnapshot,
    Vec<u64>,
) {
    let clock = Arc::new(SimClock::new(50_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), seed).with_latency(3, 4));
    let store = ShardStore::spawn_with_clock(64, clock.clone());
    let endpoints = [
        (1u64, "sim://dst-1"),
        (2u64, "sim://dst-2"),
        (3u64, "sim://dst-3"),
    ];
    let snap = full_sim_topology(*b"homekv-nomos-dst", 1, &endpoints);
    let handler = Arc::new(
        ShardRequestHandler::local(store.clone())
            .with_clock(clock.clone())
            .with_topology(snap),
    );
    for &(_, ep) in &endpoints {
        transport.register_endpoint(ep, handler.clone());
        transport.set_fault_profile(
            ep,
            Some(SimFaultProfile {
                drop_request_reset_bps: 700,
                drop_request_timeout_bps: 700,
                drop_response_reset_bps: 800,
                drop_response_timeout_bps: 800,
                truncate_response_reset_bps: 700,
                timeout_advance_ms: 2_500,
                truncate_keep_bytes: 9,
                data_only: true,
            }),
        );
    }

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec![
            "sim://dst-1".into(),
            "sim://dst-2".into(),
            "sim://dst-3".into(),
        ])
        .with_clock(clock)
        .with_rng_seed(seed ^ 0xA5A5_5A5A_1234_5678)
        .with_retry_policy(RetryPolicy {
            max_attempts: 12,
            base_backoff_ms: 5,
            max_backoff_ms: 50,
            per_attempt_timeout_ms: 2_000,
            request_timeout_ms: 60_000,
        }),
        transport,
    )
    .expect("create dst client");

    let shards = [0u16, 7u16, 19u16, 42u16];
    let mut trace = Vec::with_capacity(40);
    for step in 0..40u32 {
        let shard = shards[(step as usize) % shards.len()];
        let idx = step / 4;
        let cmd = match step % 10 {
            0 => DataCommand::Set {
                key: key_for_shard(shard, &format!("dst-kv-{idx}")),
                value: format!("val-{step}").into_bytes(),
                condition: SetCondition::Always,
                ttl: TtlSpec::RelativeMs(20_000),
                return_prev: false,
            },
            1 => DataCommand::Incr {
                key: key_for_shard(shard, &format!("dst-cnt-{}", idx % 3)),
            },
            2 => DataCommand::Set {
                key: key_for_shard(shard, &format!("dst-cas-{}", idx % 2)),
                value: format!("cas-{step}").into_bytes(),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::Keep,
                return_prev: true,
            },
            3 => DataCommand::HIncrBy {
                key: key_for_shard(shard, "dst-hash"),
                field: format!("f{}", idx % 3).into_bytes(),
                delta: 3,
            },
            4 => DataCommand::LPush {
                key: key_for_shard(shard, "dst-list"),
                values: vec![format!("item-{step}").into_bytes()],
            },
            5 => DataCommand::LPop {
                key: key_for_shard(shard, "dst-list"),
                count: 1,
            },
            6 => DataCommand::SAdd {
                key: key_for_shard(shard, "dst-set"),
                members: vec![format!("m-{}", step % 5).into_bytes()],
            },
            7 => DataCommand::ZAdd {
                key: key_for_shard(shard, "dst-zset"),
                options: ZAddOptions::default(),
                items: vec![(
                    TotalF64::new(f64::from(step)).unwrap(),
                    format!("zm-{}", step % 4).into_bytes(),
                )],
            },
            8 => DataCommand::ZIncrBy {
                key: key_for_shard(shard, "dst-zset"),
                delta: 1.5,
                member: format!("zm-{}", step % 4).into_bytes(),
            },
            _ => DataCommand::Get {
                key: key_for_shard(shard, &format!("dst-kv-{}", idx.saturating_sub(1))),
            },
        };
        trace.push(client.execute_command(cmd).await);
    }

    let mut digests = Vec::with_capacity(shards.len());
    for shard in shards {
        digests.push(store.state_digest_on_shard(shard).await.unwrap());
    }
    let metrics = client.metrics();
    store.shutdown().await.unwrap();
    (trace, metrics, digests)
}

async fn run_scenario(transport_name: &'static str, scenario: &'static str) -> ClientSdkRow {
    let baseline = baseline_client_metric_names();
    let is_sim = transport_name == "sim-transport";

    match scenario {
        "pipelined-cancel-safety" => {
            let (root, node) =
                start_placement_node(&format!("pipe-{transport_name}"), vec![7]).await;
            let leader = wait_shard_leader(&node, 7).await;
            let gate_key = key_for_shard(7, "pipe-cancel-gate");
            let (slow_started_tx, mut slow_started_rx) = mpsc::channel(16);
            let (gate_started_tx, mut gate_started_rx) = mpsc::channel(4);
            let slow_release = Arc::new(Notify::new());
            let gate_release = Arc::new(Notify::new());
            let gate_released = Arc::new(AtomicBool::new(false));
            let fast_completed = Arc::new(AtomicUsize::new(0));

            let clock: Arc<dyn Clock> = if is_sim {
                Arc::new(SimClock::new(10_000))
            } else {
                Arc::new(SystemClock)
            };

            let (sim_transport, endpoints, leader_server_metrics, tcp_server) = if is_sim {
                let sim_clock = Arc::new(SimClock::new(10_000));
                let sim = Arc::new(SimClientTransport::new(sim_clock, 9301));
                let endpoints = BTreeMap::from([
                    (1, "sim://pipe-1".to_string()),
                    (2, "sim://pipe-2".to_string()),
                    (3, "sim://pipe-3".to_string()),
                    (4, "sim://pipe-4".to_string()),
                ]);
                for id in 1..=4u64 {
                    let base_h =
                        Arc::new(node.data_plane_handler(id, endpoints.clone(), 64, clock.clone()));
                    if id == leader {
                        let wrapped = Arc::new(CancelGateHandler {
                            inner: base_h,
                            gate_key: gate_key.clone(),
                            slow_started_tx: slow_started_tx.clone(),
                            slow_release: slow_release.clone(),
                            fast_completed: fast_completed.clone(),
                            expected_fast: 8,
                            gate_started_tx: gate_started_tx.clone(),
                            gate_release: gate_release.clone(),
                            gate_released: gate_released.clone(),
                        });
                        sim.register_endpoint(endpoints[&id].clone(), wrapped);
                    } else {
                        sim.register_endpoint(endpoints[&id].clone(), base_h);
                    }
                }
                let srv_metrics = sim
                    .endpoint_metrics(&endpoints[&leader])
                    .expect("sim leader metrics");
                (Some(sim), endpoints, srv_metrics, None)
            } else {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let leader_addr = listener.local_addr().unwrap().to_string();
                let mut endpoints = BTreeMap::new();
                for id in 1..=4u64 {
                    if id == leader {
                        endpoints.insert(id, leader_addr.clone());
                    } else {
                        endpoints.insert(id, format!("127.0.0.1:{}", 39_100 + id));
                    }
                }
                let base_h =
                    Arc::new(node.data_plane_handler(leader, endpoints.clone(), 64, clock.clone()));
                let wrapped = Arc::new(CancelGateHandler {
                    inner: base_h,
                    gate_key: gate_key.clone(),
                    slow_started_tx,
                    slow_release,
                    fast_completed: fast_completed.clone(),
                    expected_fast: 8,
                    gate_started_tx,
                    gate_release: gate_release.clone(),
                    gate_released: gate_released.clone(),
                });
                let srv_metrics = Arc::new(DataPlaneV2Metrics::default());
                let metrics_clone = srv_metrics.clone();
                let task = tokio::spawn(async move {
                    let _ = serve_listener_v2_with_metrics(
                        listener,
                        wrapped,
                        CodecLimitsV2::default(),
                        RuntimeLimits::default(),
                        metrics_clone,
                    )
                    .await;
                });
                let srv = TcpServerTask {
                    addr: leader_addr,
                    task,
                };
                (None, endpoints, srv_metrics, Some(srv))
            };

            let leader_ep = endpoints[&leader].clone();
            let cfg = ClientConfig::new(vec![leader_ep.clone()])
                .with_clock(clock)
                .with_max_in_flight_per_conn(64);
            let client = match sim_transport.as_ref() {
                Some(sim) => HomeKvClient::with_transport(cfg, sim.clone()).unwrap(),
                None => HomeKvClient::connect(cfg).await.unwrap(),
            };
            client.refresh_topology(None).await.unwrap();

            // Phase A: concurrent out-of-order pipelining (8 slow + 8 fast on same connection).
            let mut slow_keys = Vec::with_capacity(8);
            let mut slow_tasks = Vec::with_capacity(8);
            for i in 0..8usize {
                let k = key_for_shard(7, &format!("pipe-slow-{i}"));
                slow_keys.push(k.clone());
                let c = client.clone();
                slow_tasks.push(tokio::spawn(async move {
                    c.execute_command(DataCommand::Set {
                        key: k,
                        value: format!("slow-val-{i}").into_bytes(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    })
                    .await
                }));
            }
            for _ in 0..8 {
                assert!(slow_started_rx.recv().await.is_some());
            }
            let inflight_during_slow = client.metrics().in_flight_requests;
            let mut fast_keys = Vec::with_capacity(8);
            let mut fast_tasks = Vec::with_capacity(8);
            for i in 0..8usize {
                let k = key_for_shard(7, &format!("pipe-fast-{i}"));
                fast_keys.push(k.clone());
                let c = client.clone();
                fast_tasks.push(tokio::spawn(async move {
                    c.execute_command(DataCommand::Set {
                        key: k,
                        value: format!("fast-val-{i}").into_bytes(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    })
                    .await
                }));
            }
            let mut pipelined_concurrent_ok = inflight_during_slow == 8;
            for t in fast_tasks {
                pipelined_concurrent_ok &= matches!(
                    t.await,
                    Ok(Ok(DataResponse::Mutation(MutationResult {
                        applied: true,
                        ..
                    })))
                );
            }
            for t in slow_tasks {
                pipelined_concurrent_ok &= matches!(
                    t.await,
                    Ok(Ok(DataResponse::Mutation(MutationResult {
                        applied: true,
                        ..
                    })))
                );
            }

            // Phase B: mid-flight future cancellation (`drop`) while server holds gate_key.
            let cancelled_mid_flight;
            {
                let cancel_fut = client.execute_command(DataCommand::Get {
                    key: gate_key.clone(),
                });
                tokio::pin!(cancel_fut);
                tokio::select! {
                    _ = &mut cancel_fut => panic!("gated cancel request finished prematurely"),
                    got = gate_started_rx.recv() => {
                        cancelled_mid_flight = got.is_some();
                    }
                }
            }
            tokio::task::yield_now().await;
            let cleared_after_drop = client.metrics().in_flight_requests == 0;

            // Sibling requests run while the cancelled request is still held at server.
            let mut sibling_tasks = Vec::with_capacity(4);
            for i in 0..4usize {
                let c = client.clone();
                let k = key_for_shard(7, &format!("pipe-sib-{i}"));
                sibling_tasks.push(tokio::spawn(async move {
                    c.execute_command(DataCommand::Incr { key: k }).await
                }));
            }
            let mut sibling_after_cancel_ok = cleared_after_drop;
            for t in sibling_tasks {
                sibling_after_cancel_ok &= matches!(t.await, Ok(Ok(DataResponse::Int(1))));
            }

            // Release cancelled request so server emits late response frame onto live stream.
            gate_released.store(true, Ordering::Release);
            gate_release.notify_waiters();
            tokio::task::yield_now().await;

            // Follow-up requests verify stream framing & state integrity on same connection.
            for i in 0..4usize {
                let r_slow = client
                    .execute_command(DataCommand::Get {
                        key: slow_keys[i].clone(),
                    })
                    .await;
                let r_fast = client
                    .execute_command(DataCommand::Get {
                        key: fast_keys[i].clone(),
                    })
                    .await;
                sibling_after_cancel_ok &= r_slow
                    == Ok(DataResponse::OptBytes(Some(
                        format!("slow-val-{i}").into_bytes(),
                    )));
                sibling_after_cancel_ok &= r_fast
                    == Ok(DataResponse::OptBytes(Some(
                        format!("fast-val-{i}").into_bytes(),
                    )));
            }

            wait_for(
                || async {
                    let s = leader_server_metrics.snapshot();
                    (s.in_flight_requests == 0 && s.v2_data_completed >= 29).then_some(())
                },
                Duration::from_secs(5),
                "server idle after cancel",
            )
            .await;

            let m = client.metrics();
            let srv_snap = leader_server_metrics.snapshot();
            let no_reconnect_on_cancel = m.active_connections == 1
                && m.retries_transport == 0
                && m.retries_total == 0
                && m.requests_failed == 0
                && srv_snap.active_connections == 1
                && srv_snap.peak_connections == 1
                && sim_transport
                    .as_ref()
                    .is_none_or(|sim| sim.connect_count(&leader_ep) == 1);

            let (metrics_series_count, metrics_json_key_count, metrics_keys_match) =
                check_client_metrics_series(&m, &baseline);

            if let Some(srv) = tcp_server {
                srv.shutdown();
            }
            node.shutdown();
            drop(root);

            let ok = pipelined_concurrent_ok
                && cancelled_mid_flight
                && sibling_after_cancel_ok
                && no_reconnect_on_cancel
                && m.in_flight_requests == 0
                && metrics_keys_match;

            ClientSdkRow {
                transport: transport_name,
                scenario,
                status: if ok {
                    if is_sim {
                        "sim-pipelined-cancel-ok"
                    } else {
                        "tcp-pipelined-cancel-ok"
                    }
                } else {
                    "pipelined-cancel-failed"
                },
                in_flight_at_rest: m.in_flight_requests,
                pipelined_concurrent_ok,
                cancelled_mid_flight,
                sibling_after_cancel_ok,
                no_reconnect_on_cancel,
                coalesced_topology_ok: false,
                topology_refreshes: 0,
                nonvoter_redirect_converged: false,
                follower_redirect_converged: false,
                redirects_received: 0,
                epoch_regressed: false,
                stale_redirect_rejected: false,
                token_reused_identical: false,
                dedup_hits: 0,
                double_applied: false,
                ambiguous_fail_closed: false,
                ambiguous_retries: 0,
                safe_read_write_retried: false,
                wrong_type_fast_fail: false,
                wrong_shard_fast_fail: false,
                domain_errors_received: 0,
                retries_transport: m.retries_transport,
                retries_total: m.retries_total,
                tokens_minted: m.idempotency_tokens_minted,
                purity_audit_ok: false,
                dst_replay_parity: false,
                churn_verified: false,
                metrics_series_count,
                metrics_json_key_count,
                metrics_keys_match,
            }
        }
        "monotonic-route-convergence" => {
            let (root, node) =
                start_placement_node(&format!("route-{transport_name}"), vec![7]).await;
            let leader = wait_shard_leader(&node, 7).await;
            let state = node.committed_state().await.unwrap();
            let voters = state.placements[&7].voters;
            let follower = voters
                .into_iter()
                .find(|id| *id != leader)
                .expect("follower voter");
            let standby = [1u64, 2, 3, 4]
                .into_iter()
                .find(|id| !voters.contains(id))
                .expect("standby node");

            let clock: Arc<dyn Clock> = if is_sim {
                Arc::new(SimClock::new(20_000))
            } else {
                Arc::new(SystemClock)
            };

            let mut servers: Vec<DataPlaneV2ServerHandle> = Vec::new();
            let mut extra_tcp: Vec<TcpServerTask> = Vec::new();

            let (
                sim_transport,
                endpoints,
                standby_notopo_ep,
                follower_notopo_ep,
                stale_leader_ep,
                standby_notopo_handler,
                follower_notopo_handler,
            ) = if is_sim {
                let sim = Arc::new(SimClientTransport::new(
                    Arc::new(SimClock::new(20_000)),
                    9302,
                ));
                let endpoints = BTreeMap::from([
                    (1, "sim://route-1".to_string()),
                    (2, "sim://route-2".to_string()),
                    (3, "sim://route-3".to_string()),
                    (4, "sim://route-4".to_string()),
                ]);
                for id in 1..=4u64 {
                    let h =
                        Arc::new(node.data_plane_handler(id, endpoints.clone(), 32, clock.clone()));
                    sim.register_endpoint(endpoints[&id].clone(), h);
                }
                let standby_h = Arc::new(node.data_plane_handler(
                    standby,
                    endpoints.clone(),
                    32,
                    clock.clone(),
                ));
                let follower_h = Arc::new(node.data_plane_handler(
                    follower,
                    endpoints.clone(),
                    32,
                    clock.clone(),
                ));
                let standby_nt = "sim://route-standby-notopo".to_string();
                let follower_nt = "sim://route-follower-notopo".to_string();
                let stale_ep = "sim://route-leader-epoch3".to_string();
                sim.register_endpoint(
                    standby_nt.clone(),
                    Arc::new(NoTopologyHandler {
                        inner: standby_h.clone(),
                    }),
                );
                sim.register_endpoint(
                    follower_nt.clone(),
                    Arc::new(NoTopologyHandler {
                        inner: follower_h.clone(),
                    }),
                );
                sim.register_endpoint(
                    stale_ep.clone(),
                    Arc::new(Epoch3StaleRedirectHandler {
                        inner: Arc::new(node.data_plane_handler(
                            leader,
                            endpoints.clone(),
                            32,
                            clock.clone(),
                        )),
                        leader_id: leader,
                        leader_ep: stale_ep.clone(),
                        stale_redirect: RouteRedirect {
                            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                            route_epoch: 1,
                            leader_hint: Some(follower),
                            endpoint_hint: Some(endpoints[&follower].clone()),
                        },
                        inject_once: AtomicBool::new(true),
                    }),
                );
                (
                    Some(sim),
                    endpoints,
                    standby_nt,
                    follower_nt,
                    stale_ep,
                    standby_h,
                    follower_h,
                )
            } else {
                let mut listeners = BTreeMap::new();
                let mut endpoints = BTreeMap::new();
                for id in 1..=4u64 {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    endpoints.insert(id, listener.local_addr().unwrap().to_string());
                    listeners.insert(id, listener);
                }
                for id in 1..=4u64 {
                    let h = node
                        .serve_data_plane_v2_listener(
                            id,
                            listeners.remove(&id).unwrap(),
                            endpoints.clone(),
                            CodecLimitsV2::default(),
                            RuntimeLimits::default(),
                            32,
                            clock.clone(),
                        )
                        .unwrap();
                    servers.push(h);
                }
                let standby_h = Arc::new(node.data_plane_handler(
                    standby,
                    endpoints.clone(),
                    32,
                    clock.clone(),
                ));
                let follower_h = Arc::new(node.data_plane_handler(
                    follower,
                    endpoints.clone(),
                    32,
                    clock.clone(),
                ));
                let standby_srv = TcpServerTask::start(Arc::new(NoTopologyHandler {
                    inner: standby_h.clone(),
                }))
                .await;
                let follower_srv = TcpServerTask::start(Arc::new(NoTopologyHandler {
                    inner: follower_h.clone(),
                }))
                .await;
                let stale_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let stale_ep = stale_listener.local_addr().unwrap().to_string();
                let stale_handler = Arc::new(Epoch3StaleRedirectHandler {
                    inner: Arc::new(node.data_plane_handler(
                        leader,
                        endpoints.clone(),
                        32,
                        clock.clone(),
                    )),
                    leader_id: leader,
                    leader_ep: stale_ep.clone(),
                    stale_redirect: RouteRedirect {
                        format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                        route_epoch: 1,
                        leader_hint: Some(follower),
                        endpoint_hint: Some(endpoints[&follower].clone()),
                    },
                    inject_once: AtomicBool::new(true),
                });
                let stale_metrics = Arc::new(DataPlaneV2Metrics::default());
                let stale_task = tokio::spawn(async move {
                    let _ = serve_listener_v2_with_metrics(
                        stale_listener,
                        stale_handler,
                        CodecLimitsV2::default(),
                        RuntimeLimits::default(),
                        stale_metrics,
                    )
                    .await;
                });
                let stale_srv = TcpServerTask {
                    addr: stale_ep.clone(),
                    task: stale_task,
                };
                let standby_nt = standby_srv.addr.clone();
                let follower_nt = follower_srv.addr.clone();
                extra_tcp.push(standby_srv);
                extra_tcp.push(follower_srv);
                extra_tcp.push(stale_srv);
                (
                    None,
                    endpoints,
                    standby_nt,
                    follower_nt,
                    stale_ep,
                    standby_h,
                    follower_h,
                )
            };

            // A. Cold-start coalesced TopologyQuery from standby seed.
            let cold_cfg = ClientConfig::new(vec![endpoints[&standby].clone()])
                .with_clock(clock.clone())
                .with_rng_seed(93021);
            let cold_client = match sim_transport.as_ref() {
                Some(sim) => HomeKvClient::with_transport(cold_cfg, sim.clone()).unwrap(),
                None => HomeKvClient::connect(cold_cfg).await.unwrap(),
            };
            let mut cold_tasks = Vec::with_capacity(16);
            for i in 0..16usize {
                let c = cold_client.clone();
                let k = key_for_shard(7, &format!("cold-route-{i}"));
                cold_tasks.push(tokio::spawn(async move {
                    c.execute_command(DataCommand::Get { key: k }).await
                }));
            }
            let mut coalesced_topology_ok = true;
            for t in cold_tasks {
                coalesced_topology_ok &= matches!(t.await, Ok(Ok(DataResponse::OptBytes(None))));
            }
            let cold_m = cold_client.metrics();
            coalesced_topology_ok &= cold_m.topology_refreshes == 1
                && cold_client.cached_route(7).is_some_and(|r| {
                    r.target_endpoint == endpoints[&leader] && r.epoch == state.placement_epoch
                });

            // B. Non-voter NotCommittedVoter RouteRedirect -> converges to leader.
            let nv_cfg = ClientConfig::new(vec![standby_notopo_ep]).with_clock(clock.clone());
            let nv_client = match sim_transport.as_ref() {
                Some(sim) => HomeKvClient::with_transport(nv_cfg, sim.clone()).unwrap(),
                None => HomeKvClient::connect(nv_cfg).await.unwrap(),
            };
            let k_nv = key_for_shard(7, "nv-redir-k");
            let nv_res = nv_client
                .execute_command(DataCommand::Incr { key: k_nv.clone() })
                .await;
            let nv_m = nv_client.metrics();
            let nonvoter_redirect_converged = nv_res == Ok(DataResponse::Int(1))
                && nv_m.redirects_received >= 1
                && nv_m.retries_stale_route >= 1
                && nv_m.retries_transport == 0
                && standby_notopo_handler
                    .ingress_metrics()
                    .not_committed_voter_redirects
                    == 1
                && nv_client
                    .cached_route(7)
                    .is_some_and(|r| r.target_endpoint == endpoints[&leader]);

            // C. Committed follower NotLeader RouteRedirect -> converges to leader.
            let fol_cfg = ClientConfig::new(vec![follower_notopo_ep]).with_clock(clock.clone());
            let fol_client = match sim_transport.as_ref() {
                Some(sim) => HomeKvClient::with_transport(fol_cfg, sim.clone()).unwrap(),
                None => HomeKvClient::connect(fol_cfg).await.unwrap(),
            };
            let k_fol = key_for_shard(7, "fol-redir-k");
            let fol_res = fol_client
                .execute_command(DataCommand::Set {
                    key: k_fol.clone(),
                    value: b("via-follower-redirect"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Keep,
                    return_prev: false,
                })
                .await;
            let fol_m = fol_client.metrics();
            let follower_redirect_converged = matches!(
                fol_res,
                Ok(DataResponse::Mutation(MutationResult { applied: true, .. }))
            ) && fol_m.redirects_received == 1
                && fol_m.retries_stale_route == 1
                && fol_m.retries_transport == 0
                && follower_notopo_handler
                    .ingress_metrics()
                    .not_leader_redirects
                    == 1
                && fol_client
                    .cached_route(7)
                    .is_some_and(|r| r.target_endpoint == endpoints[&leader]);

            // D. Stale lower-epoch RouteRedirect & TopologySnapshot rejection (epoch 3 vs epoch 1).
            let stale_cfg = ClientConfig::new(vec![stale_leader_ep.clone()]).with_clock(clock);
            let stale_client = match sim_transport.as_ref() {
                Some(sim) => HomeKvClient::with_transport(stale_cfg, sim.clone()).unwrap(),
                None => HomeKvClient::connect(stale_cfg).await.unwrap(),
            };
            stale_client.refresh_topology(None).await.unwrap();
            let epoch_before = stale_client.cached_route(7).unwrap().epoch;
            let wire_after_stale = stale_client
                .execute_command(DataCommand::Get { key: k_fol })
                .await;
            let epoch_after = stale_client.cached_route(7).unwrap().epoch;
            let target_after = stale_client.cached_route(7).unwrap().target_endpoint;

            let mut cache = ShardRouteCache::new(vec![endpoints[&1].clone()]);
            cache.apply_topology(full_sim_topology(
                *b"homekv-stale-chk",
                3,
                &[
                    (1, endpoints[&1].as_str()),
                    (2, endpoints[&2].as_str()),
                    (3, endpoints[&3].as_str()),
                ],
            ));
            let cache_outcome = cache.apply_redirect(
                7,
                &endpoints[&1],
                &RouteRedirect {
                    format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                    route_epoch: 1,
                    leader_hint: Some(2),
                    endpoint_hint: Some(endpoints[&2].clone()),
                },
            );
            let epoch_regressed =
                epoch_before != 3 || epoch_after < epoch_before || cache.get(7).unwrap().epoch != 3;
            let stale_redirect_rejected = wire_after_stale
                == Ok(DataResponse::OptBytes(Some(b("via-follower-redirect"))))
                && !epoch_regressed
                && target_after == stale_leader_ep
                && stale_client.metrics().redirects_received == 1
                && cache_outcome == RedirectApplyOutcome::IgnoredStale
                && cache.get(7).unwrap().target_endpoint == endpoints[&1];

            let redirects_received = nv_m.redirects_received + fol_m.redirects_received;
            let retries_total = cold_m.retries_total + nv_m.retries_total + fol_m.retries_total;
            let retries_transport =
                cold_m.retries_transport + nv_m.retries_transport + fol_m.retries_transport;
            let in_flight_at_rest = cold_m.in_flight_requests
                + nv_m.in_flight_requests
                + fol_m.in_flight_requests
                + stale_client.metrics().in_flight_requests;
            let (metrics_series_count, metrics_json_key_count, metrics_keys_match) =
                check_client_metrics_series(&fol_client.metrics(), &baseline);

            for srv in extra_tcp {
                srv.shutdown();
            }
            for srv in servers {
                srv.shutdown().await;
            }
            node.shutdown();
            drop(root);

            let ok = coalesced_topology_ok
                && cold_m.topology_refreshes == 1
                && nonvoter_redirect_converged
                && follower_redirect_converged
                && stale_redirect_rejected
                && !epoch_regressed
                && in_flight_at_rest == 0
                && metrics_keys_match;

            ClientSdkRow {
                transport: transport_name,
                scenario,
                status: if ok {
                    if is_sim {
                        "sim-monotonic-route-ok"
                    } else {
                        "tcp-monotonic-route-ok"
                    }
                } else {
                    "monotonic-route-failed"
                },
                in_flight_at_rest,
                pipelined_concurrent_ok: false,
                cancelled_mid_flight: false,
                sibling_after_cancel_ok: false,
                no_reconnect_on_cancel: false,
                coalesced_topology_ok,
                topology_refreshes: cold_m.topology_refreshes,
                nonvoter_redirect_converged,
                follower_redirect_converged,
                redirects_received,
                epoch_regressed,
                stale_redirect_rejected,
                token_reused_identical: false,
                dedup_hits: 0,
                double_applied: false,
                ambiguous_fail_closed: false,
                ambiguous_retries: 0,
                safe_read_write_retried: false,
                wrong_type_fast_fail: false,
                wrong_shard_fast_fail: false,
                domain_errors_received: 0,
                retries_transport,
                retries_total,
                tokens_minted: nv_m.idempotency_tokens_minted + fol_m.idempotency_tokens_minted,
                purity_audit_ok: false,
                dst_replay_parity: false,
                churn_verified: false,
                metrics_series_count,
                metrics_json_key_count,
                metrics_keys_match,
            }
        }
        "default-dedup-retry-once" => {
            let (root, node) =
                start_placement_node(&format!("dedup-{transport_name}"), vec![7]).await;
            let leader = wait_shard_leader(&node, 7).await;
            let state = node.committed_state().await.unwrap();
            let standby = [1u64, 2, 3, 4]
                .into_iter()
                .find(|id| !state.placements[&7].voters.contains(id))
                .expect("standby");

            let recorded = Arc::new(Mutex::new(Vec::new()));
            let clock: Arc<dyn Clock> = if is_sim {
                Arc::new(SimClock::new(30_000))
            } else {
                Arc::new(SystemClock)
            };

            let mut servers: Vec<DataPlaneV2ServerHandle> = Vec::new();
            let mut extra_tcp: Vec<TcpServerTask> = Vec::new();
            let mut proxy_opt: Option<TcpLoopbackDropProxy> = None;

            let (sim_transport, seed_ep, leader_ep) = if is_sim {
                let sim = Arc::new(SimClientTransport::new(
                    Arc::new(SimClock::new(30_000)),
                    9303,
                ));
                let endpoints = BTreeMap::from([
                    (1, "sim://dedup-1".to_string()),
                    (2, "sim://dedup-2".to_string()),
                    (3, "sim://dedup-3".to_string()),
                    (4, "sim://dedup-4".to_string()),
                ]);
                for id in 1..=4u64 {
                    let base_h =
                        Arc::new(node.data_plane_handler(id, endpoints.clone(), 32, clock.clone()));
                    if id == leader {
                        sim.register_endpoint(
                            endpoints[&id].clone(),
                            Arc::new(TokenRecorderHandler {
                                inner: base_h,
                                recorded: recorded.clone(),
                            }),
                        );
                    } else {
                        sim.register_endpoint(endpoints[&id].clone(), base_h);
                    }
                }
                let seed = endpoints[&standby].clone();
                let ldr = endpoints[&leader].clone();
                (Some(sim), seed, ldr)
            } else {
                let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let upstream_addr = upstream_listener.local_addr().unwrap().to_string();
                let proxy = TcpLoopbackDropProxy::start(upstream_addr.clone()).await;
                let proxy_addr = proxy.addr.clone();

                let mut listeners = BTreeMap::new();
                let mut final_endpoints = BTreeMap::new();
                for id in 1..=4u64 {
                    if id == leader {
                        final_endpoints.insert(id, proxy_addr.clone());
                    } else {
                        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                        final_endpoints.insert(id, listener.local_addr().unwrap().to_string());
                        listeners.insert(id, listener);
                    }
                }
                let leader_metrics = Arc::new(DataPlaneV2Metrics::default());
                let leader_handler = Arc::new(TokenRecorderHandler {
                    inner: Arc::new(node.data_plane_handler(
                        leader,
                        final_endpoints.clone(),
                        32,
                        clock.clone(),
                    )),
                    recorded: recorded.clone(),
                });
                let leader_task = tokio::spawn(async move {
                    let _ = serve_listener_v2_with_metrics(
                        upstream_listener,
                        leader_handler,
                        CodecLimitsV2::default(),
                        RuntimeLimits::default(),
                        leader_metrics,
                    )
                    .await;
                });
                extra_tcp.push(TcpServerTask {
                    addr: upstream_addr,
                    task: leader_task,
                });
                for (id, listener) in listeners {
                    let h = node
                        .serve_data_plane_v2_listener(
                            id,
                            listener,
                            final_endpoints.clone(),
                            CodecLimitsV2::default(),
                            RuntimeLimits::default(),
                            32,
                            clock.clone(),
                        )
                        .unwrap();
                    servers.push(h);
                }
                let seed = final_endpoints[&standby].clone();
                proxy_opt = Some(proxy);
                (None, seed, proxy_addr)
            };

            let cfg = ClientConfig::new(vec![seed_ep])
                .with_clock(clock)
                .with_client_id(0xDEAD_C11E_9303)
                .with_retry_policy(RetryPolicy {
                    max_attempts: 6,
                    base_backoff_ms: 5,
                    max_backoff_ms: 20,
                    per_attempt_timeout_ms: 2_000,
                    request_timeout_ms: 10_000,
                });
            let client = match sim_transport.as_ref() {
                Some(sim) => HomeKvClient::with_transport(cfg, sim.clone()).unwrap(),
                None => HomeKvClient::connect(cfg).await.unwrap(),
            };
            client.refresh_topology(None).await.unwrap();

            let k_incr = key_for_shard(7, "dedup-incr");
            if let Some(sim) = sim_transport.as_ref() {
                sim.queue_data_fault(&leader_ep, SimFault::DropResponseAndReset);
            } else if let Some(proxy) = proxy_opt.as_ref() {
                proxy.queue_drop_data_response(1);
            }
            let r_incr = client
                .execute_command(DataCommand::Incr {
                    key: k_incr.clone(),
                })
                .await;
            let r_get_incr = client
                .execute_command(DataCommand::GetInt { key: k_incr })
                .await;

            let k_cas = key_for_shard(7, "dedup-cas");
            let r_seed = client
                .execute_command(DataCommand::Set {
                    key: k_cas.clone(),
                    value: b("v1"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Keep,
                    return_prev: false,
                })
                .await;

            if let Some(sim) = sim_transport.as_ref() {
                sim.queue_data_fault(&leader_ep, SimFault::DropResponseAndReset);
            } else if let Some(proxy) = proxy_opt.as_ref() {
                proxy.queue_drop_data_response(1);
            }
            let r_cas = client
                .execute_command(DataCommand::Set {
                    key: k_cas.clone(),
                    value: b("v2"),
                    condition: SetCondition::IfVersion(1),
                    ttl: TtlSpec::Keep,
                    return_prev: true,
                })
                .await;
            let r_inspect = client
                .execute_command(DataCommand::Inspect { key: k_cas })
                .await;

            let calls = recorded.lock().unwrap_or_else(|e| e.into_inner()).clone();
            let token_reused_identical = calls.len() == 7
                && calls[0].0 != calls[1].0
                && calls[0].1.is_some()
                && calls[0].1 == calls[1].1
                && calls[2].1.is_none()
                && calls[3].1.is_none()
                && calls[4].0 != calls[5].0
                && calls[4].1.is_some()
                && calls[4].1 == calls[5].1
                && calls[4].1 != calls[0].1
                && calls[6].1.is_none();

            let dedup_hits = node
                .group_state_machine(7, leader)
                .unwrap()
                .data_metrics()
                .await
                .dedup_hits;

            let double_applied = r_incr != Ok(DataResponse::Int(1))
                || r_get_incr != Ok(DataResponse::OptInt(Some(1)))
                || !matches!(
                    r_seed,
                    Ok(DataResponse::Mutation(MutationResult {
                        applied: true,
                        version: 1,
                        ..
                    }))
                )
                || r_cas
                    != Ok(DataResponse::Mutation(MutationResult {
                        applied: true,
                        version: 2,
                        prev_value: Some(DataValue::Bytes(b("v1"))),
                    }))
                || !matches!(
                    r_inspect,
                    Ok(DataResponse::Entry(Some(entry)))
                        if entry.version == 2 && entry.value == DataValue::Bytes(b("v2"))
                );

            let m = client.metrics();
            let (metrics_series_count, metrics_json_key_count, metrics_keys_match) =
                check_client_metrics_series(&m, &baseline);

            if let Some(proxy) = proxy_opt {
                proxy.shutdown();
            }
            for srv in extra_tcp {
                srv.shutdown();
            }
            for srv in servers {
                srv.shutdown().await;
            }
            node.shutdown();
            drop(root);

            let ok = token_reused_identical
                && !double_applied
                && dedup_hits >= 2
                && m.retries_transport == 2
                && m.retries_total >= 2
                && m.retries_total == m.retries_transport + m.retries_stale_route
                && m.idempotency_tokens_minted == 2
                && m.in_flight_requests == 0
                && metrics_keys_match;

            ClientSdkRow {
                transport: transport_name,
                scenario,
                status: if ok {
                    if is_sim {
                        "sim-dedup-retry-once-ok"
                    } else {
                        "tcp-dedup-retry-once-ok"
                    }
                } else {
                    "dedup-retry-once-failed"
                },
                in_flight_at_rest: m.in_flight_requests,
                pipelined_concurrent_ok: false,
                cancelled_mid_flight: false,
                sibling_after_cancel_ok: false,
                no_reconnect_on_cancel: false,
                coalesced_topology_ok: false,
                topology_refreshes: 0,
                nonvoter_redirect_converged: false,
                follower_redirect_converged: false,
                redirects_received: 0,
                epoch_regressed: false,
                stale_redirect_rejected: false,
                token_reused_identical,
                dedup_hits,
                double_applied,
                ambiguous_fail_closed: false,
                ambiguous_retries: 0,
                safe_read_write_retried: false,
                wrong_type_fast_fail: false,
                wrong_shard_fast_fail: false,
                domain_errors_received: 0,
                retries_transport: m.retries_transport,
                retries_total: m.retries_total,
                tokens_minted: m.idempotency_tokens_minted,
                purity_audit_ok: false,
                dst_replay_parity: false,
                churn_verified: false,
                metrics_series_count,
                metrics_json_key_count,
                metrics_keys_match,
            }
        }
        "untokenized-ambiguous-fail-closed" => {
            let (root, node) =
                start_placement_node(&format!("ambig-{transport_name}"), vec![7]).await;
            let leader = wait_shard_leader(&node, 7).await;
            let state = node.committed_state().await.unwrap();
            let standby = [1u64, 2, 3, 4]
                .into_iter()
                .find(|id| !state.placements[&7].voters.contains(id))
                .expect("standby");
            let clock: Arc<dyn Clock> = if is_sim {
                Arc::new(SimClock::new(40_000))
            } else {
                Arc::new(SystemClock)
            };

            let mut servers: Vec<DataPlaneV2ServerHandle> = Vec::new();
            let mut extra_tcp: Vec<TcpServerTask> = Vec::new();
            let mut proxy_opt: Option<TcpLoopbackDropProxy> = None;

            let (sim_transport, seed_ep, leader_ep) = if is_sim {
                let sim = Arc::new(SimClientTransport::new(
                    Arc::new(SimClock::new(40_000)),
                    9304,
                ));
                let endpoints = BTreeMap::from([
                    (1, "sim://ambig-1".to_string()),
                    (2, "sim://ambig-2".to_string()),
                    (3, "sim://ambig-3".to_string()),
                    (4, "sim://ambig-4".to_string()),
                ]);
                for id in 1..=4u64 {
                    let h =
                        Arc::new(node.data_plane_handler(id, endpoints.clone(), 32, clock.clone()));
                    sim.register_endpoint(endpoints[&id].clone(), h);
                }
                (
                    Some(sim),
                    endpoints[&standby].clone(),
                    endpoints[&leader].clone(),
                )
            } else {
                let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let upstream_addr = upstream_listener.local_addr().unwrap().to_string();
                let proxy = TcpLoopbackDropProxy::start(upstream_addr.clone()).await;
                let proxy_addr = proxy.addr.clone();

                let mut listeners = BTreeMap::new();
                let mut final_endpoints = BTreeMap::new();
                for id in 1..=4u64 {
                    if id == leader {
                        final_endpoints.insert(id, proxy_addr.clone());
                    } else {
                        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                        final_endpoints.insert(id, listener.local_addr().unwrap().to_string());
                        listeners.insert(id, listener);
                    }
                }
                let leader_handler = Arc::new(node.data_plane_handler(
                    leader,
                    final_endpoints.clone(),
                    32,
                    clock.clone(),
                ));
                let srv_metrics = Arc::new(DataPlaneV2Metrics::default());
                let srv_task = tokio::spawn(async move {
                    let _ = serve_listener_v2_with_metrics(
                        upstream_listener,
                        leader_handler,
                        CodecLimitsV2::default(),
                        RuntimeLimits::default(),
                        srv_metrics,
                    )
                    .await;
                });
                extra_tcp.push(TcpServerTask {
                    addr: upstream_addr,
                    task: srv_task,
                });
                for (id, listener) in listeners {
                    let h = node
                        .serve_data_plane_v2_listener(
                            id,
                            listener,
                            final_endpoints.clone(),
                            CodecLimitsV2::default(),
                            RuntimeLimits::default(),
                            32,
                            clock.clone(),
                        )
                        .unwrap();
                    servers.push(h);
                }
                let seed = final_endpoints[&standby].clone();
                proxy_opt = Some(proxy);
                (None, seed, proxy_addr)
            };

            let cfg = ClientConfig::new(vec![seed_ep])
                .with_clock(clock)
                .with_idempotency_mode(IdempotencyMode::Disabled)
                .with_retry_policy(RetryPolicy {
                    max_attempts: 6,
                    base_backoff_ms: 5,
                    max_backoff_ms: 20,
                    per_attempt_timeout_ms: 2_000,
                    request_timeout_ms: 10_000,
                });
            let client = match sim_transport.as_ref() {
                Some(sim) => HomeKvClient::with_transport(cfg, sim.clone()).unwrap(),
                None => HomeKvClient::connect(cfg).await.unwrap(),
            };
            client.refresh_topology(None).await.unwrap();

            // 1. Untokenized Incr with post-send disconnect -> AmbiguousOutcome, 0 retries.
            let k_incr = key_for_shard(7, "ambig-incr");
            if let Some(sim) = sim_transport.as_ref() {
                sim.queue_data_fault(&leader_ep, SimFault::DropResponseAndReset);
            } else if let Some(proxy) = proxy_opt.as_ref() {
                proxy.queue_drop_data_response(1);
            }
            let incr_err = client
                .execute_command(DataCommand::Incr {
                    key: k_incr.clone(),
                })
                .await;
            let after_ambig = client.metrics();
            let ambiguous_fail_closed = incr_err == Err(ClientError::AmbiguousOutcome)
                && after_ambig.requests_failed == 1
                && after_ambig.idempotency_tokens_minted == 0;
            let ambiguous_retries = after_ambig.retries_total;

            // Server applied Incr once (not double-applied).
            let check_incr = client
                .execute_command(DataCommand::GetInt { key: k_incr })
                .await;
            let double_applied = check_incr != Ok(DataResponse::OptInt(Some(1)));

            // 2. Unconditionally idempotent Set(Always) & read Get DO safely retry!
            let k_safe = key_for_shard(7, "ambig-safe");
            if let Some(sim) = sim_transport.as_ref() {
                sim.queue_data_fault(&leader_ep, SimFault::DropResponseAndReset);
            } else if let Some(proxy) = proxy_opt.as_ref() {
                proxy.queue_drop_data_response(1);
            }
            let set_res = client
                .execute_command(DataCommand::Set {
                    key: k_safe.clone(),
                    value: b("safe-ok"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Keep,
                    return_prev: false,
                })
                .await;

            if let Some(sim) = sim_transport.as_ref() {
                sim.queue_data_fault(&leader_ep, SimFault::DropResponseAndReset);
            } else if let Some(proxy) = proxy_opt.as_ref() {
                proxy.queue_drop_data_response(1);
            }
            let get_res = client
                .execute_command(DataCommand::Get { key: k_safe })
                .await;

            let m = client.metrics();
            let safe_read_write_retried = matches!(
                set_res,
                Ok(DataResponse::Mutation(MutationResult { applied: true, .. }))
            ) && get_res
                == Ok(DataResponse::OptBytes(Some(b("safe-ok"))))
                && m.retries_transport == 2
                && m.retries_total >= 2
                && m.retries_total == m.retries_transport + m.retries_stale_route
                && m.idempotency_tokens_minted == 0;
            let (metrics_series_count, metrics_json_key_count, metrics_keys_match) =
                check_client_metrics_series(&m, &baseline);

            if let Some(proxy) = proxy_opt {
                proxy.shutdown();
            }
            for srv in extra_tcp {
                srv.shutdown();
            }
            for srv in servers {
                srv.shutdown().await;
            }
            node.shutdown();
            drop(root);

            let ok = ambiguous_fail_closed
                && ambiguous_retries == 0
                && !double_applied
                && safe_read_write_retried
                && m.in_flight_requests == 0
                && metrics_keys_match;

            ClientSdkRow {
                transport: transport_name,
                scenario,
                status: if ok {
                    if is_sim {
                        "sim-ambiguous-fail-closed-ok"
                    } else {
                        "tcp-ambiguous-fail-closed-ok"
                    }
                } else {
                    "ambiguous-fail-closed-failed"
                },
                in_flight_at_rest: m.in_flight_requests,
                pipelined_concurrent_ok: false,
                cancelled_mid_flight: false,
                sibling_after_cancel_ok: false,
                no_reconnect_on_cancel: false,
                coalesced_topology_ok: false,
                topology_refreshes: 0,
                nonvoter_redirect_converged: false,
                follower_redirect_converged: false,
                redirects_received: 0,
                epoch_regressed: false,
                stale_redirect_rejected: false,
                token_reused_identical: false,
                dedup_hits: 0,
                double_applied,
                ambiguous_fail_closed,
                ambiguous_retries,
                safe_read_write_retried,
                wrong_type_fast_fail: false,
                wrong_shard_fast_fail: false,
                domain_errors_received: 0,
                retries_transport: m.retries_transport,
                retries_total: m.retries_total,
                tokens_minted: m.idempotency_tokens_minted,
                purity_audit_ok: false,
                dst_replay_parity: false,
                churn_verified: false,
                metrics_series_count,
                metrics_json_key_count,
                metrics_keys_match,
            }
        }
        "domain-error-fast-fail" => {
            let (root, node) =
                start_placement_node(&format!("domerr-{transport_name}"), vec![7]).await;
            let leader = wait_shard_leader(&node, 7).await;
            let state = node.committed_state().await.unwrap();
            let standby = [1u64, 2, 3, 4]
                .into_iter()
                .find(|id| !state.placements[&7].voters.contains(id))
                .expect("standby");

            let wrong_shard_key = key_for_shard(7, "force-wrong-shard");
            let clock: Arc<dyn Clock> = if is_sim {
                Arc::new(SimClock::new(50_000))
            } else {
                Arc::new(SystemClock)
            };

            let mut servers: Vec<DataPlaneV2ServerHandle> = Vec::new();
            let mut extra_tcp: Vec<TcpServerTask> = Vec::new();

            let (sim_transport, seed_ep, leader_handler) = if is_sim {
                let sim = Arc::new(SimClientTransport::new(
                    Arc::new(SimClock::new(50_000)),
                    9305,
                ));
                let endpoints = BTreeMap::from([
                    (1, "sim://de-1".to_string()),
                    (2, "sim://de-2".to_string()),
                    (3, "sim://de-3".to_string()),
                    (4, "sim://de-4".to_string()),
                ]);
                let mut ldr_h = None;
                for id in 1..=4u64 {
                    let base_h =
                        Arc::new(node.data_plane_handler(id, endpoints.clone(), 32, clock.clone()));
                    if id == leader {
                        ldr_h = Some(base_h.clone());
                        sim.register_endpoint(
                            endpoints[&id].clone(),
                            Arc::new(WrongShardMutatorHandler {
                                inner: base_h,
                                force_wrong_shard_key: wrong_shard_key.clone(),
                            }),
                        );
                    } else {
                        sim.register_endpoint(endpoints[&id].clone(), base_h);
                    }
                }
                (Some(sim), endpoints[&standby].clone(), ldr_h.unwrap())
            } else {
                let mut listeners = BTreeMap::new();
                let mut endpoints = BTreeMap::new();
                for id in 1..=4u64 {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    endpoints.insert(id, listener.local_addr().unwrap().to_string());
                    listeners.insert(id, listener);
                }
                let mut ldr_h = None;
                for id in 1..=4u64 {
                    let listener = listeners.remove(&id).unwrap();
                    if id == leader {
                        let base_h = Arc::new(node.data_plane_handler(
                            id,
                            endpoints.clone(),
                            32,
                            clock.clone(),
                        ));
                        ldr_h = Some(base_h.clone());
                        let wrapped = Arc::new(WrongShardMutatorHandler {
                            inner: base_h,
                            force_wrong_shard_key: wrong_shard_key.clone(),
                        });
                        let srv_metrics = Arc::new(DataPlaneV2Metrics::default());
                        let task = tokio::spawn(async move {
                            let _ = serve_listener_v2_with_metrics(
                                listener,
                                wrapped,
                                CodecLimitsV2::default(),
                                RuntimeLimits::default(),
                                srv_metrics,
                            )
                            .await;
                        });
                        extra_tcp.push(TcpServerTask {
                            addr: endpoints[&id].clone(),
                            task,
                        });
                    } else {
                        let h = node
                            .serve_data_plane_v2_listener(
                                id,
                                listener,
                                endpoints.clone(),
                                CodecLimitsV2::default(),
                                RuntimeLimits::default(),
                                32,
                                clock.clone(),
                            )
                            .unwrap();
                        servers.push(h);
                    }
                }
                (None, endpoints[&standby].clone(), ldr_h.unwrap())
            };

            let cfg = ClientConfig::new(vec![seed_ep]).with_clock(clock);
            let client = match sim_transport.as_ref() {
                Some(sim) => HomeKvClient::with_transport(cfg, sim.clone()).unwrap(),
                None => HomeKvClient::connect(cfg).await.unwrap(),
            };
            client.refresh_topology(None).await.unwrap();

            let k_wt = key_for_shard(7, "de-wrong-type");
            let seed_res = client
                .execute_command(DataCommand::Set {
                    key: k_wt.clone(),
                    value: b("not-an-integer"),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Keep,
                    return_prev: false,
                })
                .await;
            let wt_err = client
                .execute_command(DataCommand::Incr { key: k_wt.clone() })
                .await;
            let ws_err = client
                .execute_command(DataCommand::Get {
                    key: wrong_shard_key,
                })
                .await;
            let get_after = client.execute_command(DataCommand::Get { key: k_wt }).await;

            let m = client.metrics();
            let wrong_type_fast_fail = matches!(seed_res, Ok(DataResponse::Mutation(_)))
                && wt_err == Err(ClientError::Data(DataError::WrongType))
                && get_after == Ok(DataResponse::OptBytes(Some(b("not-an-integer"))));
            let wrong_shard_fast_fail = ws_err == Err(ClientError::Protocol(Status::WrongShard))
                && leader_handler.ingress_metrics().wrong_shard_rejections == 1;
            let (metrics_series_count, metrics_json_key_count, metrics_keys_match) =
                check_client_metrics_series(&m, &baseline);

            for srv in extra_tcp {
                srv.shutdown();
            }
            for srv in servers {
                srv.shutdown().await;
            }
            node.shutdown();
            drop(root);

            let ok = wrong_type_fast_fail
                && wrong_shard_fast_fail
                && m.domain_errors_received == 1
                && m.retries_total == 0
                && m.retries_transport == 0
                && m.requests_failed == 2
                && m.in_flight_requests == 0
                && metrics_keys_match;

            ClientSdkRow {
                transport: transport_name,
                scenario,
                status: if ok {
                    if is_sim {
                        "sim-domain-fast-fail-ok"
                    } else {
                        "tcp-domain-fast-fail-ok"
                    }
                } else {
                    "domain-fast-fail-failed"
                },
                in_flight_at_rest: m.in_flight_requests,
                pipelined_concurrent_ok: false,
                cancelled_mid_flight: false,
                sibling_after_cancel_ok: false,
                no_reconnect_on_cancel: false,
                coalesced_topology_ok: false,
                topology_refreshes: 0,
                nonvoter_redirect_converged: false,
                follower_redirect_converged: false,
                redirects_received: 0,
                epoch_regressed: false,
                stale_redirect_rejected: false,
                token_reused_identical: false,
                dedup_hits: 0,
                double_applied: false,
                ambiguous_fail_closed: false,
                ambiguous_retries: 0,
                safe_read_write_retried: false,
                wrong_type_fast_fail,
                wrong_shard_fast_fail,
                domain_errors_received: m.domain_errors_received,
                retries_transport: m.retries_transport,
                retries_total: m.retries_total,
                tokens_minted: m.idempotency_tokens_minted,
                purity_audit_ok: false,
                dst_replay_parity: false,
                churn_verified: false,
                metrics_series_count,
                metrics_json_key_count,
                metrics_keys_match,
            }
        }
        "dst-purity-and-fixed-metrics" => {
            let purity_audit_ok = audit_client_src_purity();

            let (dst_replay_parity, dst_retries_transport, dst_retries_total, dst_tokens) =
                if is_sim {
                    let seed = 0x5EED_D570_9306_0001;
                    let ((trace_a, metrics_a, digests_a), (trace_b, metrics_b, digests_b)) =
                        tokio::task::spawn_blocking(move || {
                            let run_once = || {
                                let rt = tokio::runtime::Builder::new_current_thread()
                                    .enable_all()
                                    .build()
                                    .expect("build current_thread DST runtime");
                                rt.block_on(run_dst_workload(seed))
                            };
                            (run_once(), run_once())
                        })
                        .await
                        .expect("join DST replay worker");
                    let parity = trace_a.len() == 40
                        && trace_a == trace_b
                        && metrics_a == metrics_b
                        && digests_a == digests_b
                        && metrics_a.requests_total == 40
                        && metrics_a.requests_succeeded == 40
                        && metrics_a.requests_failed == 0
                        && metrics_a.retries_transport > 0
                        && metrics_a.idempotency_tokens_minted > 0
                        && metrics_a.in_flight_requests == 0;
                    (
                        parity,
                        metrics_a.retries_transport,
                        metrics_a.retries_total,
                        metrics_a.idempotency_tokens_minted,
                    )
                } else {
                    (false, 0, 0, 0)
                };

            // Multi-shard / key / endpoint / client churn over real PlacementNode (shards 0 and 7).
            let (root, node) =
                start_placement_node(&format!("churn-{transport_name}"), vec![0, 7]).await;
            let _leader0 = wait_shard_leader(&node, 0).await;
            let _leader7 = wait_shard_leader(&node, 7).await;
            let state = node.committed_state().await.unwrap();
            let clock: Arc<dyn Clock> = if is_sim {
                Arc::new(SimClock::new(60_000))
            } else {
                Arc::new(SystemClock)
            };

            let mut servers: Vec<DataPlaneV2ServerHandle> = Vec::new();
            let (sim_transport, endpoints) = if is_sim {
                let sim = Arc::new(SimClientTransport::new(
                    Arc::new(SimClock::new(60_000)),
                    9306,
                ));
                let endpoints = BTreeMap::from([
                    (1, "sim://churn-1".to_string()),
                    (2, "sim://churn-2".to_string()),
                    (3, "sim://churn-3".to_string()),
                    (4, "sim://churn-4".to_string()),
                ]);
                for id in 1..=4u64 {
                    let h =
                        Arc::new(node.data_plane_handler(id, endpoints.clone(), 32, clock.clone()));
                    sim.register_endpoint(endpoints[&id].clone(), h);
                }
                (Some(sim), endpoints)
            } else {
                let mut listeners = BTreeMap::new();
                let mut endpoints = BTreeMap::new();
                for id in 1..=4u64 {
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    endpoints.insert(id, listener.local_addr().unwrap().to_string());
                    listeners.insert(id, listener);
                }
                for id in 1..=4u64 {
                    let h = node
                        .serve_data_plane_v2_listener(
                            id,
                            listeners.remove(&id).unwrap(),
                            endpoints.clone(),
                            CodecLimitsV2::default(),
                            RuntimeLimits::default(),
                            32,
                            clock.clone(),
                        )
                        .unwrap();
                    servers.push(h);
                }
                (None, endpoints)
            };

            let mut churn_verified = true;
            let mut last_metrics = HomeKvClientMetricsSnapshot::default();
            let mut total_churn_tokens = 0u64;
            let mut total_churn_retries = 0u64;
            let mut total_churn_transport_retries = 0u64;
            let mut total_inflight_at_rest = 0usize;

            for (cidx, seeds) in [
                vec![endpoints[&1].clone(), endpoints[&4].clone()],
                vec![endpoints[&2].clone(), endpoints[&3].clone()],
            ]
            .into_iter()
            .enumerate()
            {
                let cfg = ClientConfig::new(seeds)
                    .with_clock(clock.clone())
                    .with_client_id(50_000 + cidx as u64);
                let client = match sim_transport.as_ref() {
                    Some(sim) => HomeKvClient::with_transport(cfg, sim.clone()).unwrap(),
                    None => HomeKvClient::connect(cfg).await.unwrap(),
                };
                for i in 0..16u32 {
                    let shard = if i % 2 == 0 { 0 } else { 7 };
                    let k = key_for_shard(shard, &format!("churn-{cidx}-{i}"));
                    let res = if i % 3 == 0 {
                        client
                            .execute_command(DataCommand::Incr { key: k.clone() })
                            .await
                    } else {
                        client
                            .execute_command(DataCommand::Set {
                                key: k.clone(),
                                value: format!("cv-{i}").into_bytes(),
                                condition: SetCondition::Always,
                                ttl: TtlSpec::Keep,
                                return_prev: false,
                            })
                            .await
                    };
                    churn_verified &= res.is_ok();
                    let snap = client.metrics();
                    let (sc, jc, km) = check_client_metrics_series(&snap, &baseline);
                    churn_verified &= sc == 17 && jc == 17 && km;
                }
                // Exercise a domain error during churn too.
                let k_wt = key_for_shard(7, &format!("churn-wt-{cidx}"));
                churn_verified &= client
                    .execute_command(DataCommand::Set {
                        key: k_wt.clone(),
                        value: b("text"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    })
                    .await
                    .is_ok();
                churn_verified &= client
                    .execute_command(DataCommand::Incr { key: k_wt })
                    .await
                    == Err(ClientError::Data(DataError::WrongType));

                let snap = client.metrics();
                let (sc, jc, km) = check_client_metrics_series(&snap, &baseline);
                churn_verified &= sc == 17 && jc == 17 && km && snap.in_flight_requests == 0;
                total_churn_tokens += snap.idempotency_tokens_minted;
                total_churn_retries += snap.retries_total;
                total_churn_transport_retries += snap.retries_transport;
                total_inflight_at_rest += snap.in_flight_requests;
                last_metrics = snap;
            }

            // Verify RF=3 ShardData::state_digest() convergence across all voters on shards 0 and 7.
            for shard in [0u16, 7u16] {
                let voters = state.placements[&shard].voters;
                let converged = wait_for(
                    || async {
                        let d0 = node
                            .group_state_machine(shard, voters[0])
                            .unwrap()
                            .view_v2()
                            .await
                            .data
                            .state_digest();
                        let d1 = node
                            .group_state_machine(shard, voters[1])
                            .unwrap()
                            .view_v2()
                            .await
                            .data
                            .state_digest();
                        let d2 = node
                            .group_state_machine(shard, voters[2])
                            .unwrap()
                            .view_v2()
                            .await
                            .data
                            .state_digest();
                        (d0 == d1 && d1 == d2 && d0 != 0).then_some(true)
                    },
                    Duration::from_secs(10),
                    "shard digest convergence",
                )
                .await;
                churn_verified &= converged;
            }

            let (metrics_series_count, metrics_json_key_count, metrics_keys_match) =
                check_client_metrics_series(&last_metrics, &baseline);

            for srv in servers {
                srv.shutdown().await;
            }
            node.shutdown();
            drop(root);

            let retries_transport = if is_sim {
                dst_retries_transport + total_churn_transport_retries
            } else {
                total_churn_transport_retries
            };
            let retries_total = if is_sim {
                dst_retries_total + total_churn_retries
            } else {
                total_churn_retries
            };
            let tokens_minted = if is_sim {
                dst_tokens + total_churn_tokens
            } else {
                total_churn_tokens
            };

            let ok = purity_audit_ok
                && churn_verified
                && (!is_sim || dst_replay_parity)
                && total_inflight_at_rest == 0
                && metrics_keys_match;

            ClientSdkRow {
                transport: transport_name,
                scenario,
                status: if ok {
                    if is_sim {
                        "sim-dst-purity-metrics-ok"
                    } else {
                        "tcp-purity-metrics-ok"
                    }
                } else {
                    "dst-purity-metrics-failed"
                },
                in_flight_at_rest: total_inflight_at_rest,
                pipelined_concurrent_ok: false,
                cancelled_mid_flight: false,
                sibling_after_cancel_ok: false,
                no_reconnect_on_cancel: false,
                coalesced_topology_ok: false,
                topology_refreshes: 0,
                nonvoter_redirect_converged: false,
                follower_redirect_converged: false,
                redirects_received: 0,
                epoch_regressed: false,
                stale_redirect_rejected: false,
                token_reused_identical: false,
                dedup_hits: 0,
                double_applied: false,
                ambiguous_fail_closed: false,
                ambiguous_retries: 0,
                safe_read_write_retried: false,
                wrong_type_fast_fail: false,
                wrong_shard_fast_fail: false,
                domain_errors_received: 0,
                retries_transport,
                retries_total,
                tokens_minted,
                purity_audit_ok,
                dst_replay_parity,
                churn_verified,
                metrics_series_count,
                metrics_json_key_count,
                metrics_keys_match,
            }
        }
        other => panic!("unexpected scenario: {other}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nomos_client_sdk_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let transports = ["sim-transport", "tcp-loopback"];
    let scenarios = [
        "pipelined-cancel-safety",
        "monotonic-route-convergence",
        "default-dedup-retry-once",
        "untokenized-ambiguous-fail-closed",
        "domain-error-fast-fail",
        "dst-purity-and-fixed-metrics",
    ];
    let mut rows = Vec::with_capacity(transports.len() * scenarios.len());
    for transport in transports {
        for scenario in scenarios {
            let row = run_scenario(transport, scenario).await;
            rows.push(row.to_edn());
        }
    }
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("client_sdk.edn"), body).expect("write client_sdk.edn");
}
