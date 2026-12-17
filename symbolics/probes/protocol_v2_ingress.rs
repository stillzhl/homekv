use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use homekv::data_model::{
    DataCommand, DataError, DataResponse, IdempotencyToken, SetCondition, SimClock, SystemClock,
    TotalF64, TtlSpec, ZAddOptions,
};
use homekv::data_plane::{
    decode_prefix_versioned, decode_response, decode_response_v2, encode_request,
    encode_request_v2, CodecError, CodecLimits, CodecLimitsV2, FrameKind, Request, RequestBody,
    RequestPayloadV2, RequestV2, Response, ResponsePayloadV2, ResponseV2, Status, TopologyNodeInfo,
    TopologyShardInfo, TopologySnapshot, FRAME_PREFIX_LEN, VERSION_V1, VERSION_V2,
};
use homekv::data_plane_adapter::ShardRequestHandler;
use homekv::data_plane_runtime::{
    serve_stream, serve_stream_v2, serve_stream_v2_with_metrics, DataPlaneV2Metrics,
    DataPlaneV2MetricsSnapshot, RequestHandler, RequestHandlerV2, RuntimeError, RuntimeLimits,
};
use homekv::placement::{CatalogCommand, CatalogResponse, EligibleNode, PlacementCatalog};
use homekv::placement_node::{PlacementNode, PlacementNodeConfig};
use homekv::raft::{RaftCommand, RaftNodeId};
use homekv::raft_data_plane::{
    PlacementIngressMetricsSnapshot, PlacementNodeDataPlaneHandler, ReplicatedShardRequestHandler,
};
use homekv::routing::{CommittedRouteResolver, RedirectCause, RouteRedirectMetrics};
use homekv::storage::{shard_for_key, ShardStore, LOGICAL_SHARD_COUNT};
use openraft::{EntryPayload, RaftLogReader, ServerState};
use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::sync::RwLock;
use tokio::task::JoinHandle;
use tokio::time::timeout;

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct ProbeDir {
    path: PathBuf,
}

impl ProbeDir {
    fn new(label: &str) -> Self {
        let id = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "homekv-nomos-protocol-v2-ingress-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create protocol_v2_ingress probe dir");
        Self { path }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct ScenarioRow {
    ingress: &'static str,
    scenario: &'static str,
    status: &'static str,
    v1_ok: bool,
    v2_ok: bool,
    v1_strict_rejected_v2: bool,
    wrong_shard_rejected: bool,
    state_unmutated: bool,
    catalog_counters_unmutated: bool,
    redirect_status_ok: bool,
    not_voter_redirected: bool,
    not_leader_redirected: bool,
    leader_hint: u64,
    endpoint_hint: String,
    route_epoch: u64,
    follow_redirect_ok: bool,
    ttl_expired_absent: bool,
    zombie_resurrected: bool,
    expire_batch_committed: bool,
    dedup_hits: u64,
    dedup_replay_exact: bool,
    topo_query_ok: bool,
    topo_bad_shard_rejected: bool,
    pending_exposed: bool,
    v2_series_count: u64,
    v2_json_key_count: u64,
    v2_metrics_keys_match: bool,
}

impl ScenarioRow {
    fn to_edn(&self) -> String {
        format!(
            "{{:ingress {} :scenario {} :status {} :v1-ok {} :v2-ok {} :v1-strict-rejected-v2 {} :wrong-shard-rejected {} :state-unmutated {} :catalog-counters-unmutated {} :redirect-status-ok {} :not-voter-redirected {} :not-leader-redirected {} :leader-hint {} :endpoint-hint {} :route-epoch {} :follow-redirect-ok {} :ttl-expired-absent {} :zombie-resurrected {} :expire-batch-committed {} :dedup-hits {} :dedup-replay-exact {} :topo-query-ok {} :topo-bad-shard-rejected {} :pending-exposed {} :v2-series-count {} :v2-json-key-count {} :v2-metrics-keys-match {}}}",
            edn_str(self.ingress),
            edn_str(self.scenario),
            edn_str(self.status),
            self.v1_ok,
            self.v2_ok,
            self.v1_strict_rejected_v2,
            self.wrong_shard_rejected,
            self.state_unmutated,
            self.catalog_counters_unmutated,
            self.redirect_status_ok,
            self.not_voter_redirected,
            self.not_leader_redirected,
            self.leader_hint,
            edn_str(&self.endpoint_hint),
            self.route_epoch,
            self.follow_redirect_ok,
            self.ttl_expired_absent,
            self.zombie_resurrected,
            self.expire_batch_committed,
            self.dedup_hits,
            self.dedup_replay_exact,
            self.topo_query_ok,
            self.topo_bad_shard_rejected,
            self.pending_exposed,
            self.v2_series_count,
            self.v2_json_key_count,
            self.v2_metrics_keys_match,
        )
    }
}

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn edn_str(s: &str) -> String {
    let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

fn limits_v2() -> CodecLimitsV2 {
    CodecLimitsV2::default()
}

fn runtime_limits() -> RuntimeLimits {
    RuntimeLimits {
        max_in_flight: 64,
        response_queue_capacity: 64,
    }
}

fn key_for_shard(target: u16, prefix: &str) -> Vec<u8> {
    (0..1_000_000u32)
        .map(|i| format!("{prefix}-{i}").into_bytes())
        .find(|key| shard_for_key(key).as_u16() == target)
        .expect("find key for shard")
}

fn data_req(
    request_id: u64,
    shard_id: u16,
    token: Option<IdempotencyToken>,
    op: DataCommand,
) -> RequestV2 {
    RequestV2 {
        request_id,
        shard_id,
        token,
        payload: RequestPayloadV2::Data(op),
    }
}

fn topo_req(request_id: u64, shard_id: u16, min_epoch: Option<u64>) -> RequestV2 {
    RequestV2 {
        request_id,
        shard_id,
        token: None,
        payload: RequestPayloadV2::TopologyQuery { min_epoch },
    }
}

fn spawn_duplex_v2<H: RequestHandlerV2>(
    handler: Arc<H>,
    metrics: Arc<DataPlaneV2Metrics>,
) -> (DuplexStream, JoinHandle<Result<(), RuntimeError>>) {
    let (client, server) = duplex(64 * 1024);
    let task = tokio::spawn(serve_stream_v2_with_metrics(
        server,
        handler,
        limits_v2(),
        runtime_limits(),
        metrics,
    ));
    (client, task)
}

async fn finish_duplex(client: DuplexStream, task: JoinHandle<Result<(), RuntimeError>>) {
    drop(client);
    let res = timeout(Duration::from_secs(5), task)
        .await
        .expect("stream server shutdown timeout")
        .expect("stream server join");
    assert!(res.is_ok(), "stream server returned error: {res:?}");
}

async fn rpc_v1(stream: &mut DuplexStream, req: &Request, limits: CodecLimits) -> Response {
    let wire = encode_request(req, limits).expect("encode v1 request");
    stream.write_all(&wire).await.expect("write v1 request");
    timeout(Duration::from_secs(10), async {
        let mut prefix = [0u8; FRAME_PREFIX_LEN];
        stream
            .read_exact(&mut prefix)
            .await
            .expect("read v1 prefix");
        let decoded = decode_prefix_versioned(&prefix, limits).expect("decode v1 prefix");
        assert_eq!(decoded.kind, FrameKind::Response);
        assert_eq!(decoded.version, VERSION_V1);
        let mut frame = prefix.to_vec();
        frame.resize(FRAME_PREFIX_LEN + decoded.payload_len as usize, 0);
        stream
            .read_exact(&mut frame[FRAME_PREFIX_LEN..])
            .await
            .expect("read v1 body");
        decode_response(&frame, limits).expect("decode v1 response")
    })
    .await
    .expect("v1 response timeout")
}

async fn rpc_v2_raw(stream: &mut DuplexStream, wire: &[u8], limits: CodecLimitsV2) -> ResponseV2 {
    stream.write_all(wire).await.expect("write v2 request");
    timeout(Duration::from_secs(10), async {
        let mut prefix = [0u8; FRAME_PREFIX_LEN];
        stream
            .read_exact(&mut prefix)
            .await
            .expect("read v2 prefix");
        let decoded = decode_prefix_versioned(&prefix, limits.base).expect("decode v2 prefix");
        assert_eq!(decoded.kind, FrameKind::Response);
        assert_eq!(decoded.version, VERSION_V2);
        let mut frame = prefix.to_vec();
        frame.resize(FRAME_PREFIX_LEN + decoded.payload_len as usize, 0);
        stream
            .read_exact(&mut frame[FRAME_PREFIX_LEN..])
            .await
            .expect("read v2 body");
        decode_response_v2(&frame, limits).expect("decode v2 response")
    })
    .await
    .expect("v2 response timeout")
}

async fn rpc_v2(stream: &mut DuplexStream, req: &RequestV2, limits: CodecLimitsV2) -> ResponseV2 {
    let wire = encode_request_v2(req, limits).expect("encode v2 request");
    rpc_v2_raw(stream, &wire, limits).await
}

async fn check_v1_strict_rejects_v2<H: RequestHandler>(handler: Arc<H>) -> bool {
    let (mut client, server) = duplex(8 * 1024);
    let task = tokio::spawn(serve_stream(
        server,
        handler,
        limits_v2().base,
        runtime_limits(),
    ));
    let v2_wire = encode_request_v2(
        &data_req(999, 0, None, DataCommand::Get { key: b("strict") }),
        limits_v2(),
    )
    .expect("encode v2 request");
    client.write_all(&v2_wire).await.expect("write v2 frame");
    drop(client);
    matches!(
        timeout(Duration::from_secs(5), task).await,
        Ok(Ok(Err(RuntimeError::Codec(
            CodecError::UnsupportedVersion(VERSION_V2)
        ))))
    )
}

fn baseline_v2_metric_names() -> Vec<&'static str> {
    DataPlaneV2MetricsSnapshot::default()
        .series()
        .iter()
        .map(|(k, _)| *k)
        .collect()
}

fn check_v2_metrics_series(
    metrics: &DataPlaneV2Metrics,
    baseline: &[&'static str],
) -> (u64, u64, bool) {
    let snap = metrics.snapshot();
    let series = snap.series();
    let series_count = series.len() as u64;
    let names: Vec<&'static str> = series.iter().map(|(k, _)| *k).collect();
    let json = serde_json::to_value(snap).expect("serialize DataPlaneV2MetricsSnapshot");
    let obj = json.as_object().expect("metrics JSON object");
    let json_key_count = obj.len() as u64;
    let series_set: BTreeSet<&str> = names.iter().copied().collect();
    let json_set: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    let keys_match = names.as_slice() == baseline
        && series_set == json_set
        && series_set.len() == DataPlaneV2MetricsSnapshot::SERIES_COUNT
        && snap.active_connections == 0
        && snap.in_flight_requests == 0;
    (series_count, json_key_count, keys_match)
}

fn check_placement_ingress_series(snap: &PlacementIngressMetricsSnapshot) -> bool {
    let series = snap.series();
    let series_set: BTreeSet<&str> = series.iter().map(|(k, _)| *k).collect();
    let json = serde_json::to_value(snap).expect("serialize PlacementIngressMetricsSnapshot");
    let obj = json.as_object().expect("ingress metrics JSON object");
    let json_set: BTreeSet<&str> = obj.keys().map(String::as_str).collect();
    series.len() == PlacementIngressMetricsSnapshot::SERIES_COUNT
        && obj.len() == PlacementIngressMetricsSnapshot::SERIES_COUNT
        && series_set == json_set
}

const CLUSTER_ID: [u8; 16] = *b"homekv-m9-nomos2";

fn make_catalog(node_count: u64) -> PlacementCatalog {
    let mut catalog = PlacementCatalog::default();
    let nodes = (1..=node_count)
        .map(|id| EligibleNode {
            node_id: id,
            raft_endpoint: format!("127.0.0.1:{}", 19_000 + id),
            failure_domain: format!("fd-{id}"),
        })
        .collect();
    assert_eq!(
        catalog
            .apply(CatalogCommand::Bootstrap {
                cluster_id: CLUSTER_ID,
                eligible_nodes: nodes,
            })
            .expect("bootstrap catalog"),
        CatalogResponse::Initialized { placement_epoch: 1 }
    );
    catalog
}

fn static_endpoints() -> BTreeMap<RaftNodeId, String> {
    BTreeMap::from([
        (1, "127.0.0.1:38001".to_string()),
        (2, "127.0.0.1:38002".to_string()),
        (3, "127.0.0.1:38003".to_string()),
        (4, "127.0.0.1:38004".to_string()),
    ])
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

async fn start_placement_node(
    tag: &str,
    shards: Vec<u16>,
    drive_interval: Duration,
) -> (ProbeDir, PlacementNode) {
    let root = ProbeDir::new(tag);
    let node = PlacementNode::start(PlacementNodeConfig {
        node_ids: vec![1, 2, 3, 4],
        catalog_voters: [1, 2, 3],
        data_dir: root.path.clone(),
        cluster_id: CLUSTER_ID,
        shards,
        drive_interval,
        reconcile_interval: Duration::from_secs(5),
        heartbeat_ms: 50,
        election_min_ms: 250,
        election_max_ms: 500,
        ..PlacementNodeConfig::default()
    })
    .await
    .expect("start PlacementNode");
    (root, node)
}

async fn wait_shard_leader(
    node: &PlacementNode,
    shard_id: u16,
    excluded: Option<RaftNodeId>,
) -> RaftNodeId {
    let state = node.committed_state().await.expect("committed catalog");
    let voters = state.placements[&shard_id].voters;
    wait_for(
        || async {
            for id in voters {
                if Some(id) == excluded {
                    continue;
                }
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
        "placement shard authoritative leader",
    )
    .await
}

async fn run_local_adapter(scenario: &'static str) -> ScenarioRow {
    let baseline = baseline_v2_metric_names();
    let metrics = Arc::new(DataPlaneV2Metrics::default());

    match scenario {
        "v1-v2-mux" => {
            let store = ShardStore::spawn(8);
            let handler = Arc::new(ShardRequestHandler::local(store.clone()));
            let key1 = b("local-mux-k1").to_vec();
            let shard1 = shard_for_key(&key1).as_u16();
            let key2 = b("local-mux-hash").to_vec();
            let shard2 = shard_for_key(&key2).as_u16();
            let key3 = b("local-mux-str").to_vec();
            let shard3 = shard_for_key(&key3).as_u16();

            // Direct serve_stream_v2 smoke check alongside serve_stream_v2_with_metrics.
            let (mut direct_client, direct_server) = duplex(16 * 1024);
            let direct_task = tokio::spawn(serve_stream_v2(
                direct_server,
                handler.clone(),
                limits_v2(),
                runtime_limits(),
            ));
            let direct_v1 = rpc_v1(
                &mut direct_client,
                &Request {
                    request_id: 1,
                    shard_id: shard1,
                    body: RequestBody::Set {
                        key: key1.clone(),
                        value: b("direct-v1"),
                    },
                },
                limits_v2().base,
            )
            .await;
            let direct_v2 = rpc_v2(
                &mut direct_client,
                &data_req(2, shard1, None, DataCommand::Get { key: key1.clone() }),
                limits_v2(),
            )
            .await;
            finish_duplex(direct_client, direct_task).await;

            let v1_strict_rejected_v2 = check_v1_strict_rejects_v2(handler.clone()).await;

            let (mut client, task) = spawn_duplex_v2(handler, metrics.clone());
            let r1 = rpc_v1(
                &mut client,
                &Request {
                    request_id: 10,
                    shard_id: shard1,
                    body: RequestBody::Set {
                        key: key1.clone(),
                        value: b("mux-v1-val"),
                    },
                },
                limits_v2().base,
            )
            .await;
            let r2 = rpc_v2(
                &mut client,
                &data_req(11, shard1, None, DataCommand::Get { key: key1.clone() }),
                limits_v2(),
            )
            .await;
            let r3 = rpc_v2(
                &mut client,
                &data_req(
                    12,
                    shard2,
                    None,
                    DataCommand::HSet {
                        key: key2,
                        entries: vec![(b("f1"), b("a")), (b("f2"), b("b"))],
                    },
                ),
                limits_v2(),
            )
            .await;
            let r4 = rpc_v1(
                &mut client,
                &Request {
                    request_id: 13,
                    shard_id: shard3,
                    body: RequestBody::Set {
                        key: key3.clone(),
                        value: b("not-an-int"),
                    },
                },
                limits_v2().base,
            )
            .await;
            let r5 = rpc_v2(
                &mut client,
                &data_req(14, shard3, None, DataCommand::Incr { key: key3.clone() }),
                limits_v2(),
            )
            .await;
            let r6 = rpc_v1(
                &mut client,
                &Request {
                    request_id: 15,
                    shard_id: shard3,
                    body: RequestBody::Get { key: key3 },
                },
                limits_v2().base,
            )
            .await;
            finish_duplex(client, task).await;

            let snap = metrics.snapshot();
            let v1_ok = direct_v1.status == Status::Ok
                && r1.status == Status::Ok
                && r4.status == Status::Ok
                && r6.status == Status::Ok
                && r6.body == b("not-an-int")
                && snap.v1_frames_accepted == 3
                && snap.v1_completed == 3;
            let v2_ok = direct_v2.status == Status::Ok
                && direct_v2.payload
                    == ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("direct-v1"))))
                && r2.status == Status::Ok
                && r2.payload
                    == ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("mux-v1-val"))))
                && r3.status == Status::Ok
                && r3.payload == ResponsePayloadV2::Data(DataResponse::Uint(2))
                && r5.status == Status::DomainError
                && r5.payload == ResponsePayloadV2::DomainError(DataError::WrongType)
                && snap.v2_frames_accepted == 3
                && snap.v2_data_completed == 3
                && snap.domain_errors == 1;

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            store.shutdown().await.expect("shutdown store");

            ScenarioRow {
                ingress: "local-adapter",
                scenario,
                status: if v1_ok && v2_ok && v1_strict_rejected_v2 {
                    "local-v1-v2-mux-ok"
                } else {
                    "local-v1-v2-mux-failed"
                },
                v1_ok,
                v2_ok,
                v1_strict_rejected_v2,
                wrong_shard_rejected: false,
                state_unmutated: false,
                catalog_counters_unmutated: false,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "wrong-shard-first" => {
            let store = ShardStore::spawn(8);
            let anchor = b("local-wrong-shard-anchor").to_vec();
            let true_shard = shard_for_key(&anchor).as_u16();
            let wrong_shard = (true_shard + 1) % LOGICAL_SHARD_COUNT;
            store
                .try_execute_at(
                    100,
                    None,
                    DataCommand::Set {
                        key: anchor.clone(),
                        value: b("initial"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                )
                .await
                .expect("seed anchor")
                .expect("seed applied");
            let before_digest = store.state_digest_on_shard(true_shard).await.unwrap();
            let before_mutations = store
                .metrics_on_shard(true_shard)
                .await
                .unwrap()
                .applied_mutations;

            let outsider_metrics = RouteRedirectMetrics::default();
            let outsider = Arc::new(
                ShardRequestHandler::local(store.clone()).with_route_resolver(
                    CommittedRouteResolver::with_metrics(
                        99,
                        Arc::new(RwLock::new(make_catalog(3))),
                        outsider_metrics.clone(),
                    ),
                ),
            );
            let uninit_metrics = RouteRedirectMetrics::default();
            let uninit = Arc::new(
                ShardRequestHandler::local(store.clone()).with_route_resolver(
                    CommittedRouteResolver::with_metrics(
                        1,
                        Arc::new(RwLock::new(PlacementCatalog::default())),
                        uninit_metrics.clone(),
                    ),
                ),
            );

            let (mut c1, t1) = spawn_duplex_v2(outsider, metrics.clone());
            let resp_outsider = rpc_v2(
                &mut c1,
                &data_req(
                    1,
                    wrong_shard,
                    None,
                    DataCommand::Set {
                        key: anchor.clone(),
                        value: b("mutated"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await;
            finish_duplex(c1, t1).await;

            let (mut c2, t2) = spawn_duplex_v2(uninit, metrics.clone());
            let resp_uninit = rpc_v2(
                &mut c2,
                &data_req(2, wrong_shard, None, DataCommand::Get { key: anchor }),
                limits_v2(),
            )
            .await;
            finish_duplex(c2, t2).await;

            let after_digest = store.state_digest_on_shard(true_shard).await.unwrap();
            let after_mutations = store
                .metrics_on_shard(true_shard)
                .await
                .unwrap()
                .applied_mutations;

            let wrong_shard_rejected = resp_outsider.status == Status::WrongShard
                && resp_outsider.payload == ResponsePayloadV2::Empty
                && resp_uninit.status == Status::WrongShard
                && resp_uninit.payload == ResponsePayloadV2::Empty;
            let state_unmutated =
                after_digest == before_digest && after_mutations == before_mutations;
            let catalog_counters_unmutated =
                outsider_metrics.total() == 0 && uninit_metrics.total() == 0;

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            store.shutdown().await.expect("shutdown store");

            ScenarioRow {
                ingress: "local-adapter",
                scenario,
                status: if wrong_shard_rejected && state_unmutated && catalog_counters_unmutated {
                    "local-wrong-shard-first-ok"
                } else {
                    "local-wrong-shard-first-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected,
                state_unmutated,
                catalog_counters_unmutated,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "not-owner-or-leader-redirect" => {
            let store = ShardStore::spawn(8);
            let key = b("local-redirect-key").to_vec();
            let shard = shard_for_key(&key).as_u16();
            let before_digest = store.state_digest_on_shard(shard).await.unwrap();
            let before_mutations = store
                .metrics_on_shard(shard)
                .await
                .unwrap()
                .applied_mutations;

            let shared_catalog = Arc::new(RwLock::new(make_catalog(3)));
            let redirect_metrics = RouteRedirectMetrics::default();
            let outsider = Arc::new(
                ShardRequestHandler::local(store.clone()).with_route_resolver(
                    CommittedRouteResolver::with_metrics(
                        99,
                        shared_catalog.clone(),
                        redirect_metrics.clone(),
                    ),
                ),
            );
            let owner = Arc::new(
                ShardRequestHandler::local(store.clone())
                    .with_route_resolver(CommittedRouteResolver::new(1, shared_catalog)),
            );

            let (mut c1, t1) = spawn_duplex_v2(outsider, metrics.clone());
            let redir_resp = rpc_v2(
                &mut c1,
                &data_req(
                    1,
                    shard,
                    None,
                    DataCommand::Set {
                        key: key.clone(),
                        value: b("from-redirect"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await;
            finish_duplex(c1, t1).await;

            let after_redir_digest = store.state_digest_on_shard(shard).await.unwrap();
            let after_redir_mutations = store
                .metrics_on_shard(shard)
                .await
                .unwrap()
                .applied_mutations;
            let state_unmutated =
                after_redir_digest == before_digest && after_redir_mutations == before_mutations;
            let not_voter_redirected = redirect_metrics
                .snapshot()
                .get(&RedirectCause::NotCommittedVoter)
                == Some(&1);

            let (redirect_status_ok, leader_hint, endpoint_hint, route_epoch) =
                match (&redir_resp.status, &redir_resp.payload) {
                    (Status::StaleRouteOrNotOwner, ResponsePayloadV2::Redirect(r)) => {
                        let lh = r.leader_hint.unwrap_or(0);
                        let ep = r.endpoint_hint.clone().unwrap_or_default();
                        (
                            lh > 0 && !ep.is_empty() && r.route_epoch > 0,
                            lh,
                            ep,
                            r.route_epoch,
                        )
                    }
                    _ => (false, 0, String::new(), 0),
                };

            let (mut c2, t2) = spawn_duplex_v2(owner, metrics.clone());
            let write_ok = rpc_v2(
                &mut c2,
                &data_req(
                    2,
                    shard,
                    None,
                    DataCommand::Set {
                        key: key.clone(),
                        value: b("from-redirect"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await;
            let read_ok = rpc_v2(
                &mut c2,
                &data_req(3, shard, None, DataCommand::Get { key }),
                limits_v2(),
            )
            .await;
            finish_duplex(c2, t2).await;

            let follow_redirect_ok = write_ok.status == Status::Ok
                && read_ok.status == Status::Ok
                && read_ok.payload
                    == ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("from-redirect"))));

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            store.shutdown().await.expect("shutdown store");

            ScenarioRow {
                ingress: "local-adapter",
                scenario,
                status: if redirect_status_ok
                    && not_voter_redirected
                    && state_unmutated
                    && follow_redirect_ok
                {
                    "local-not-voter-redirect-ok"
                } else {
                    "local-not-voter-redirect-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected: false,
                state_unmutated,
                catalog_counters_unmutated: false,
                redirect_status_ok,
                not_voter_redirected,
                not_leader_redirected: false,
                leader_hint,
                endpoint_hint,
                route_epoch,
                follow_redirect_ok,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "ttl-barrier-and-dedup" => {
            let clock = Arc::new(SimClock::new(10_000));
            let store = ShardStore::spawn_with_clock(8, clock.clone());
            let handler =
                Arc::new(ShardRequestHandler::local(store.clone()).with_clock(clock.clone()));
            let ttl_key = b("local-ttl-ephemeral").to_vec();
            let shard = shard_for_key(&ttl_key).as_u16();
            let dedup_key = key_for_shard(shard, "local-dedup");
            let tok = IdempotencyToken {
                client_id: 77,
                seq_no: 1,
            };
            let incr_op = DataCommand::IncrBy {
                key: dedup_key.clone(),
                delta: 7,
            };

            let (mut client, task) = spawn_duplex_v2(handler, metrics.clone());
            let set_ttl = rpc_v2(
                &mut client,
                &data_req(
                    1,
                    shard,
                    None,
                    DataCommand::Set {
                        key: ttl_key.clone(),
                        value: b("temp"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::RelativeMs(500),
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await;
            let first_incr = rpc_v2(
                &mut client,
                &data_req(2, shard, Some(tok), incr_op.clone()),
                limits_v2(),
            )
            .await;
            let retry_incr = rpc_v2(
                &mut client,
                &data_req(3, shard, Some(tok), incr_op),
                limits_v2(),
            )
            .await;
            let check_int = rpc_v2(
                &mut client,
                &data_req(4, shard, None, DataCommand::GetInt { key: dedup_key }),
                limits_v2(),
            )
            .await;

            clock.set_ms(10_600);
            let get_exp = rpc_v2(
                &mut client,
                &data_req(
                    5,
                    shard,
                    None,
                    DataCommand::Get {
                        key: ttl_key.clone(),
                    },
                ),
                limits_v2(),
            )
            .await;
            let exists_exp = rpc_v2(
                &mut client,
                &data_req(
                    6,
                    shard,
                    None,
                    DataCommand::Exists {
                        key: ttl_key.clone(),
                    },
                ),
                limits_v2(),
            )
            .await;
            let inspect_exp = rpc_v2(
                &mut client,
                &data_req(7, shard, None, DataCommand::Inspect { key: ttl_key }),
                limits_v2(),
            )
            .await;
            finish_duplex(client, task).await;

            let dedup_hits = store
                .metrics_v2_on_shard(shard)
                .await
                .expect("shard v2 metrics")
                .dedup_hits;
            let ttl_expired_absent = set_ttl.status == Status::Ok
                && get_exp.payload == ResponsePayloadV2::Data(DataResponse::OptBytes(None))
                && exists_exp.payload == ResponsePayloadV2::Data(DataResponse::Bool(false))
                && inspect_exp.payload == ResponsePayloadV2::Data(DataResponse::Entry(None));
            let zombie_resurrected = !ttl_expired_absent;
            let dedup_replay_exact = first_incr.payload
                == ResponsePayloadV2::Data(DataResponse::Int(7))
                && retry_incr.payload == ResponsePayloadV2::Data(DataResponse::Int(7))
                && check_int.payload == ResponsePayloadV2::Data(DataResponse::OptInt(Some(7)));

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            store.shutdown().await.expect("shutdown store");

            ScenarioRow {
                ingress: "local-adapter",
                scenario,
                status: if ttl_expired_absent && dedup_hits >= 1 && dedup_replay_exact {
                    "local-ttl-and-dedup-ok"
                } else {
                    "local-ttl-and-dedup-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected: false,
                state_unmutated: false,
                catalog_counters_unmutated: false,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent,
                zombie_resurrected,
                expire_batch_committed: false,
                dedup_hits,
                dedup_replay_exact,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "topology-pending-isolation" => {
            let mut catalog = make_catalog(4);
            let state0 = catalog.state().expect("bootstrapped catalog").clone();
            let source_voters = state0.placements[&7].voters;
            let incoming = [1u64, 2, 3, 4]
                .into_iter()
                .find(|id| !source_voters.contains(id))
                .expect("standby node");
            let mut target_voters = source_voters;
            target_voters[2] = incoming;
            target_voters.sort_unstable();
            assert!(matches!(
                catalog
                    .apply(CatalogCommand::BeginMovement {
                        expected_epoch: state0.placement_epoch,
                        operation_id: *b"nomos-local-mv01",
                        shard_id: 7,
                        target_voters,
                    })
                    .expect("begin movement"),
                CatalogResponse::MovementAccepted { .. }
            ));

            let shared_catalog = Arc::new(RwLock::new(catalog));
            let provider = Arc::new(PlacementNodeDataPlaneHandler::from_shared_catalog(
                1,
                shared_catalog.clone(),
                BTreeMap::new(),
                BTreeMap::new(),
                static_endpoints(),
                RouteRedirectMetrics::default(),
            ));
            let store = ShardStore::spawn(8);
            let handler = Arc::new(
                ShardRequestHandler::local(store.clone()).with_topology_provider(provider),
            );
            let unconfigured = Arc::new(ShardRequestHandler::local(store.clone()));

            let (mut c1, t1) = spawn_duplex_v2(handler.clone(), metrics.clone());
            let topo_ok_resp = rpc_v2(&mut c1, &topo_req(1, 0, None), limits_v2()).await;
            let mut bad_topo_wire =
                encode_request_v2(&topo_req(2, 0, None), limits_v2()).expect("encode topo");
            bad_topo_wire[21] = 7;
            let topo_bad_wire_resp = rpc_v2_raw(&mut c1, &bad_topo_wire, limits_v2()).await;
            finish_duplex(c1, t1).await;
            let topo_bad_direct_resp = handler.handle_v2(topo_req(4, 7, None)).await;

            let (mut c2, t2) = spawn_duplex_v2(unconfigured, metrics.clone());
            let topo_unavail = rpc_v2(&mut c2, &topo_req(3, 0, None), limits_v2()).await;
            finish_duplex(c2, t2).await;

            let (topo_query_ok, pending_exposed) =
                match (&topo_ok_resp.status, &topo_ok_resp.payload) {
                    (Status::Ok, ResponsePayloadV2::Topology(snap)) => {
                        let s7 = snap.shards.iter().find(|s| s.shard_id == 7);
                        let ok = snap.placement_epoch == state0.placement_epoch
                            && snap.nodes.len() == 4
                            && topo_unavail.status == Status::ClosedOrUnavailable
                            && s7.is_some_and(|s| s.voters == source_voters);
                        let exposed = s7.is_none_or(|s| {
                            s.voters == target_voters || s.voters.contains(&incoming)
                        });
                        (ok, exposed)
                    }
                    _ => (false, true),
                };
            let topo_bad_shard_rejected = topo_bad_wire_resp.status == Status::MalformedRequest
                && topo_bad_direct_resp.status == Status::MalformedRequest;

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            store.shutdown().await.expect("shutdown store");

            ScenarioRow {
                ingress: "local-adapter",
                scenario,
                status: if topo_query_ok && topo_bad_shard_rejected && !pending_exposed {
                    "local-topology-pending-isolated-ok"
                } else {
                    "local-topology-pending-isolated-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected: false,
                state_unmutated: false,
                catalog_counters_unmutated: false,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok,
                topo_bad_shard_rejected,
                pending_exposed,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "fixed-metrics-series" => {
            let store = ShardStore::spawn(16);
            let shared_catalog = Arc::new(RwLock::new(make_catalog(3)));
            let snap_fixture = TopologySnapshot {
                cluster_id: CLUSTER_ID,
                placement_epoch: 1,
                nodes: vec![TopologyNodeInfo {
                    node_id: 1,
                    data_endpoint: "127.0.0.1:38001".to_string(),
                    failure_domain: "fd-1".to_string(),
                }],
                shards: vec![TopologyShardInfo {
                    shard_id: 0,
                    voters: [1, 2, 3],
                    desired_leader: 1,
                    leader_hint: Some(1),
                    epoch: 1,
                }],
            };
            let owner = Arc::new(
                ShardRequestHandler::local(store.clone())
                    .with_route_resolver(CommittedRouteResolver::new(1, shared_catalog.clone()))
                    .with_topology(snap_fixture),
            );
            let outsider = Arc::new(
                ShardRequestHandler::local(store.clone())
                    .with_route_resolver(CommittedRouteResolver::new(99, shared_catalog)),
            );

            let (mut c1, t1) = spawn_duplex_v2(owner, metrics.clone());
            assert_eq!(
                rpc_v1(
                    &mut c1,
                    &Request {
                        request_id: 1,
                        shard_id: shard_for_key(b"churn-v1").as_u16(),
                        body: RequestBody::Set {
                            key: b("churn-v1"),
                            value: b("v1"),
                        },
                    },
                    limits_v2().base
                )
                .await
                .status,
                Status::Ok
            );
            for i in 0..40u64 {
                let k = format!("local-churn-{i}").into_bytes();
                let s = shard_for_key(&k).as_u16();
                assert_eq!(
                    rpc_v2(
                        &mut c1,
                        &data_req(
                            10 + i * 2,
                            s,
                            None,
                            DataCommand::Set {
                                key: k.clone(),
                                value: format!("val-{i}").into_bytes(),
                                condition: SetCondition::Always,
                                ttl: TtlSpec::Keep,
                                return_prev: false,
                            }
                        ),
                        limits_v2()
                    )
                    .await
                    .status,
                    Status::Ok
                );
                assert_eq!(
                    rpc_v2(
                        &mut c1,
                        &data_req(11 + i * 2, s, None, DataCommand::Get { key: k }),
                        limits_v2()
                    )
                    .await
                    .status,
                    Status::Ok
                );
            }
            let z_k = b("local-churn-zset").to_vec();
            let z_s = shard_for_key(&z_k).as_u16();
            assert_eq!(
                rpc_v2(
                    &mut c1,
                    &data_req(
                        200,
                        z_s,
                        None,
                        DataCommand::ZAdd {
                            key: z_k.clone(),
                            options: ZAddOptions::default(),
                            items: vec![(TotalF64::new(3.5).unwrap(), b("m"))],
                        }
                    ),
                    limits_v2()
                )
                .await
                .status,
                Status::Ok
            );
            assert_eq!(
                rpc_v2(
                    &mut c1,
                    &data_req(201, z_s, None, DataCommand::Incr { key: z_k.clone() }),
                    limits_v2()
                )
                .await
                .status,
                Status::DomainError
            );
            assert_eq!(
                rpc_v2(
                    &mut c1,
                    &data_req(
                        202,
                        (z_s + 1) % LOGICAL_SHARD_COUNT,
                        None,
                        DataCommand::Get { key: z_k }
                    ),
                    limits_v2()
                )
                .await
                .status,
                Status::WrongShard
            );
            assert_eq!(
                rpc_v2(&mut c1, &topo_req(203, 0, None), limits_v2())
                    .await
                    .status,
                Status::Ok
            );
            finish_duplex(c1, t1).await;

            let (mut c2, t2) = spawn_duplex_v2(outsider, metrics.clone());
            let rk = b("local-churn-redir").to_vec();
            assert_eq!(
                rpc_v2(
                    &mut c2,
                    &data_req(
                        300,
                        shard_for_key(&rk).as_u16(),
                        None,
                        DataCommand::Get { key: rk }
                    ),
                    limits_v2()
                )
                .await
                .status,
                Status::StaleRouteOrNotOwner
            );
            finish_duplex(c2, t2).await;

            let snap = metrics.snapshot();
            let (v2_series_count, v2_json_key_count, keys_ok) =
                check_v2_metrics_series(&metrics, &baseline);
            let counts_ok = snap.v1_frames_accepted == 1
                && snap.v2_frames_accepted >= 84
                && snap.v2_topology_completed == 1
                && snap.domain_errors == 1
                && snap.redirects_sent == 1;
            let v2_metrics_keys_match = keys_ok && counts_ok;
            store.shutdown().await.expect("shutdown store");

            ScenarioRow {
                ingress: "local-adapter",
                scenario,
                status: if v2_metrics_keys_match {
                    "local-fixed-metrics-24-ok"
                } else {
                    "local-fixed-metrics-24-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected: false,
                state_unmutated: false,
                catalog_counters_unmutated: false,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        other => panic!("unexpected local-adapter scenario: {other}"),
    }
}

async fn run_placement_multi_group(scenario: &'static str) -> ScenarioRow {
    let baseline = baseline_v2_metric_names();
    let metrics = Arc::new(DataPlaneV2Metrics::default());
    let endpoints = static_endpoints();

    match scenario {
        "v1-v2-mux" => {
            let (root, node) =
                start_placement_node("place-v1-v2-mux", vec![0, 7], Duration::from_secs(5)).await;
            let leader0 = wait_shard_leader(&node, 0, None).await;
            let leader7 = wait_shard_leader(&node, 7, None).await;
            let handler7 = Arc::new(node.data_plane_handler(
                leader7,
                endpoints.clone(),
                16,
                Arc::new(SystemClock),
            ));
            let handler0 =
                Arc::new(node.data_plane_handler(leader0, endpoints, 16, Arc::new(SystemClock)));
            assert!(handler7.shard_handler(7).is_some());

            let key7 = key_for_shard(7, "place-mux-k7");
            let key7_str = key_for_shard(7, "place-mux-str");
            let key0 = key_for_shard(0, "place-mux-hash");

            // Direct serve_stream_v2 smoke check over PlacementNode::data_plane_handler.
            let (mut direct_client, direct_server) = duplex(16 * 1024);
            let direct_task = tokio::spawn(serve_stream_v2(
                direct_server,
                handler7.clone(),
                limits_v2(),
                runtime_limits(),
            ));
            let direct_v1 = rpc_v1(
                &mut direct_client,
                &Request {
                    request_id: 1,
                    shard_id: 7,
                    body: RequestBody::Set {
                        key: key7.clone(),
                        value: b("place-direct-v1"),
                    },
                },
                limits_v2().base,
            )
            .await;
            let direct_v2 = rpc_v2(
                &mut direct_client,
                &data_req(2, 7, None, DataCommand::Get { key: key7.clone() }),
                limits_v2(),
            )
            .await;
            finish_duplex(direct_client, direct_task).await;

            let v1_strict_rejected_v2 = check_v1_strict_rejects_v2(handler7.clone()).await;

            let (mut c7, t7) = spawn_duplex_v2(handler7.clone(), metrics.clone());
            let r1 = rpc_v1(
                &mut c7,
                &Request {
                    request_id: 10,
                    shard_id: 7,
                    body: RequestBody::Set {
                        key: key7.clone(),
                        value: b("place-mux-v1"),
                    },
                },
                limits_v2().base,
            )
            .await;
            let r2 = rpc_v2(
                &mut c7,
                &data_req(11, 7, None, DataCommand::Get { key: key7 }),
                limits_v2(),
            )
            .await;
            let r3 = rpc_v1(
                &mut c7,
                &Request {
                    request_id: 12,
                    shard_id: 7,
                    body: RequestBody::Set {
                        key: key7_str.clone(),
                        value: b("not-int"),
                    },
                },
                limits_v2().base,
            )
            .await;
            let r4 = rpc_v2(
                &mut c7,
                &data_req(
                    13,
                    7,
                    None,
                    DataCommand::Incr {
                        key: key7_str.clone(),
                    },
                ),
                limits_v2(),
            )
            .await;
            let r5 = rpc_v1(
                &mut c7,
                &Request {
                    request_id: 14,
                    shard_id: 7,
                    body: RequestBody::Get { key: key7_str },
                },
                limits_v2().base,
            )
            .await;
            finish_duplex(c7, t7).await;

            let (mut c0, t0) = spawn_duplex_v2(handler0, metrics.clone());
            let r6 = rpc_v2(
                &mut c0,
                &data_req(
                    15,
                    0,
                    None,
                    DataCommand::HSet {
                        key: key0,
                        entries: vec![(b("f1"), b("v1")), (b("f2"), b("v2"))],
                    },
                ),
                limits_v2(),
            )
            .await;
            finish_duplex(c0, t0).await;

            let snap = metrics.snapshot();
            let rep_m = handler7
                .shard_handler(7)
                .expect("shard 7 handler")
                .metrics();
            let v1_ok = direct_v1.status == Status::Ok
                && r1.status == Status::Ok
                && r3.status == Status::Ok
                && r5.status == Status::Ok
                && r5.body == b("not-int")
                && snap.v1_frames_accepted == 3
                && snap.v1_completed == 3;
            let v2_ok = direct_v2.status == Status::Ok
                && direct_v2.payload
                    == ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("place-direct-v1"))))
                && r2.status == Status::Ok
                && r2.payload
                    == ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("place-mux-v1"))))
                && r4.status == Status::DomainError
                && r4.payload == ResponsePayloadV2::DomainError(DataError::WrongType)
                && r6.status == Status::Ok
                && r6.payload == ResponsePayloadV2::Data(DataResponse::Uint(2))
                && snap.v2_frames_accepted == 3
                && snap.v2_data_completed == 3
                && snap.domain_errors == 1
                && rep_m.domain_error_responses == 1;

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            node.shutdown();
            drop(root);

            ScenarioRow {
                ingress: "placement-multi-group",
                scenario,
                status: if v1_ok && v2_ok && v1_strict_rejected_v2 {
                    "placement-v1-v2-mux-ok"
                } else {
                    "placement-v1-v2-mux-failed"
                },
                v1_ok,
                v2_ok,
                v1_strict_rejected_v2,
                wrong_shard_rejected: false,
                state_unmutated: false,
                catalog_counters_unmutated: false,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "wrong-shard-first" => {
            let (root, node) =
                start_placement_node("place-wrong-shard", vec![7], Duration::from_secs(5)).await;
            let leader = wait_shard_leader(&node, 7, None).await;
            let state = node.committed_state().await.expect("committed catalog");
            let voters = state.placements[&7].voters;
            let standby = [1u64, 2, 3, 4]
                .into_iter()
                .find(|id| !voters.contains(id))
                .expect("standby node");
            let anchor = key_for_shard(7, "place-wrong-shard-anchor");

            let leader_handler = Arc::new(node.data_plane_handler(
                leader,
                endpoints.clone(),
                16,
                Arc::new(SystemClock),
            ));
            let (mut cl, tl) = spawn_duplex_v2(leader_handler, metrics.clone());
            assert_eq!(
                rpc_v2(
                    &mut cl,
                    &data_req(
                        1,
                        7,
                        None,
                        DataCommand::Set {
                            key: anchor.clone(),
                            value: b("initial"),
                            condition: SetCondition::Always,
                            ttl: TtlSpec::Clear,
                            return_prev: false,
                        }
                    ),
                    limits_v2()
                )
                .await
                .status,
                Status::Ok
            );
            finish_duplex(cl, tl).await;

            let sm_leader = node.group_state_machine(7, leader).expect("leader sm");
            let before_digest = sm_leader.state_digest().await;
            let before_applied = sm_leader.view_v2().await.last_applied;
            let before_redir_total = node.route_redirect_metrics().total();

            let standby_handler = Arc::new(node.data_plane_handler(
                standby,
                endpoints.clone(),
                16,
                Arc::new(SystemClock),
            ));
            let uninit_handler = Arc::new(PlacementNodeDataPlaneHandler::from_shared_catalog(
                1,
                Arc::new(RwLock::new(PlacementCatalog::default())),
                BTreeMap::new(),
                BTreeMap::new(),
                endpoints,
                node.route_redirect_metrics(),
            ));

            let (mut c1, t1) = spawn_duplex_v2(standby_handler.clone(), metrics.clone());
            let resp_standby = rpc_v2(
                &mut c1,
                &data_req(
                    2,
                    0,
                    None,
                    DataCommand::Set {
                        key: anchor.clone(),
                        value: b("mutated"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await;
            finish_duplex(c1, t1).await;

            let (mut c2, t2) = spawn_duplex_v2(uninit_handler.clone(), metrics.clone());
            let resp_uninit = rpc_v2(
                &mut c2,
                &data_req(3, 0, None, DataCommand::Get { key: anchor }),
                limits_v2(),
            )
            .await;
            finish_duplex(c2, t2).await;

            let after_digest = sm_leader.state_digest().await;
            let after_applied = sm_leader.view_v2().await.last_applied;
            let standby_ing = standby_handler.ingress_metrics();
            let uninit_ing = uninit_handler.ingress_metrics();

            let wrong_shard_rejected = resp_standby.status == Status::WrongShard
                && resp_standby.payload == ResponsePayloadV2::Empty
                && resp_uninit.status == Status::WrongShard
                && resp_uninit.payload == ResponsePayloadV2::Empty
                && standby_ing.wrong_shard_rejections == 1
                && uninit_ing.wrong_shard_rejections == 1;
            let state_unmutated = after_digest == before_digest && after_applied == before_applied;
            let catalog_counters_unmutated = node.route_redirect_metrics().total()
                == before_redir_total
                && standby_ing.not_committed_voter_redirects == 0
                && standby_ing.not_leader_redirects == 0
                && uninit_ing.unavailable_responses == 0;

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            node.shutdown();
            drop(root);

            ScenarioRow {
                ingress: "placement-multi-group",
                scenario,
                status: if wrong_shard_rejected && state_unmutated && catalog_counters_unmutated {
                    "placement-wrong-shard-first-ok"
                } else {
                    "placement-wrong-shard-first-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected,
                state_unmutated,
                catalog_counters_unmutated,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "not-owner-or-leader-redirect" => {
            let (root, node) =
                start_placement_node("place-redirects", vec![7], Duration::from_secs(5)).await;
            let leader = wait_shard_leader(&node, 7, None).await;
            let state = node.committed_state().await.expect("committed catalog");
            let placement = &state.placements[&7];
            let standby = [1u64, 2, 3, 4]
                .into_iter()
                .find(|id| !placement.voters.contains(id))
                .expect("standby");
            let follower = placement
                .voters
                .into_iter()
                .find(|id| *id != leader)
                .expect("follower voter");

            let key = key_for_shard(7, "place-redir-key");
            let sm_standby = node.group_state_machine(7, standby).expect("standby sm");
            let sm_leader = node.group_state_machine(7, leader).expect("leader sm");
            let standby_digest0 = sm_standby.state_digest().await;
            let leader_digest0 = sm_leader.state_digest().await;

            let standby_handler = Arc::new(node.data_plane_handler(
                standby,
                endpoints.clone(),
                16,
                Arc::new(SystemClock),
            ));
            let follower_handler = Arc::new(node.data_plane_handler(
                follower,
                endpoints.clone(),
                16,
                Arc::new(SystemClock),
            ));

            // 1) Non-committed voter redirect (NotCommittedVoter)
            let (mut c_standby, t_standby) =
                spawn_duplex_v2(standby_handler.clone(), metrics.clone());
            let standby_resp = rpc_v2(
                &mut c_standby,
                &data_req(
                    1,
                    7,
                    None,
                    DataCommand::Set {
                        key: key.clone(),
                        value: b("rejected"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await;
            finish_duplex(c_standby, t_standby).await;

            let standby_ok = match (&standby_resp.status, &standby_resp.payload) {
                (Status::StaleRouteOrNotOwner, ResponsePayloadV2::Redirect(r)) => {
                    r.route_epoch == state.placement_epoch
                        && r.leader_hint == Some(placement.desired_leader)
                        && r.endpoint_hint.as_deref()
                            == Some(endpoints[&placement.desired_leader].as_str())
                }
                _ => false,
            } && standby_handler
                .ingress_metrics()
                .not_committed_voter_redirects
                == 1
                && node
                    .route_redirect_metrics()
                    .snapshot()
                    .get(&RedirectCause::NotCommittedVoter)
                    == Some(&1);

            // 2) Committed follower NotLeader redirect (both PlacementNodeDataPlaneHandler and direct ReplicatedShardRequestHandler)
            let follower_raft = node.group_raft(7, follower).expect("follower raft");
            let follower_sm = node.group_state_machine(7, follower).expect("follower sm");
            let standalone_follower = Arc::new(
                ReplicatedShardRequestHandler::new(follower_raft, (*follower_sm).clone(), 7, 8)
                    .with_redirect_metadata(state.placement_epoch, endpoints.clone()),
            );
            let (mut c_solo, t_solo) = spawn_duplex_v2(standalone_follower, metrics.clone());
            let solo_resp = rpc_v2(
                &mut c_solo,
                &data_req(2, 7, None, DataCommand::Get { key: key.clone() }),
                limits_v2(),
            )
            .await;
            finish_duplex(c_solo, t_solo).await;
            let solo_ok = matches!(
                (&solo_resp.status, &solo_resp.payload),
                (Status::StaleRouteOrNotOwner, ResponsePayloadV2::Redirect(r))
                    if r.leader_hint == Some(leader)
                        && r.endpoint_hint.as_deref() == Some(endpoints[&leader].as_str())
                        && r.route_epoch == state.placement_epoch
            );

            let (mut c_follower, t_follower) =
                spawn_duplex_v2(follower_handler.clone(), metrics.clone());
            let follower_resp = rpc_v2(
                &mut c_follower,
                &data_req(
                    3,
                    7,
                    None,
                    DataCommand::Set {
                        key: key.clone(),
                        value: b("landed-via-hint"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await;
            finish_duplex(c_follower, t_follower).await;

            let (follower_ok, leader_hint, endpoint_hint, route_epoch) =
                match (&follower_resp.status, &follower_resp.payload) {
                    (Status::StaleRouteOrNotOwner, ResponsePayloadV2::Redirect(r)) => {
                        let lh = r.leader_hint.unwrap_or(0);
                        let ep = r.endpoint_hint.clone().unwrap_or_default();
                        let ok = lh == leader
                            && ep == endpoints[&leader]
                            && r.route_epoch == state.placement_epoch
                            && follower_handler.ingress_metrics().not_leader_redirects == 1;
                        (ok, lh, ep, r.route_epoch)
                    }
                    _ => (false, 0, String::new(), 0),
                };

            let state_unmutated = sm_standby.state_digest().await == standby_digest0
                && sm_leader.state_digest().await == leader_digest0;

            // 3) Follow leader_hint to leader handler -> succeeds!
            let hinted_handler = Arc::new(node.data_plane_handler(
                leader_hint.max(1),
                endpoints,
                16,
                Arc::new(SystemClock),
            ));
            let (mut c_leader, t_leader) = spawn_duplex_v2(hinted_handler, metrics.clone());
            let write_ok = rpc_v2(
                &mut c_leader,
                &data_req(
                    4,
                    7,
                    None,
                    DataCommand::Set {
                        key: key.clone(),
                        value: b("landed-via-hint"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Keep,
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await;
            let read_ok = rpc_v2(
                &mut c_leader,
                &data_req(5, 7, None, DataCommand::Get { key }),
                limits_v2(),
            )
            .await;
            finish_duplex(c_leader, t_leader).await;

            let follow_redirect_ok = write_ok.status == Status::Ok
                && read_ok.status == Status::Ok
                && read_ok.payload
                    == ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b("landed-via-hint"))));
            let redirect_status_ok = standby_ok && follower_ok && solo_ok;

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            node.shutdown();
            drop(root);

            ScenarioRow {
                ingress: "placement-multi-group",
                scenario,
                status: if redirect_status_ok && state_unmutated && follow_redirect_ok {
                    "placement-voter-and-leader-redirect-ok"
                } else {
                    "placement-voter-and-leader-redirect-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected: false,
                state_unmutated,
                catalog_counters_unmutated: false,
                redirect_status_ok,
                not_voter_redirected: standby_ok,
                not_leader_redirected: follower_ok && solo_ok,
                leader_hint,
                endpoint_hint,
                route_epoch,
                follow_redirect_ok,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "ttl-barrier-and-dedup" => {
            let (root, node) =
                start_placement_node("place-ttl-dedup", vec![7], Duration::from_secs(5)).await;
            let leader1 = wait_shard_leader(&node, 7, None).await;
            let leader_clock = Arc::new(SimClock::new(10_000));
            let follower_clock = Arc::new(SimClock::new(1_000));

            let ttl_key = key_for_shard(7, "place-ttl-ephemeral");
            let dedup_key = key_for_shard(7, "place-dedup-cnt");
            let tok = IdempotencyToken {
                client_id: 77,
                seq_no: 1,
            };
            let incr_op = DataCommand::IncrBy {
                key: dedup_key.clone(),
                delta: 7,
            };

            let handler1 = Arc::new(node.data_plane_handler(
                leader1,
                endpoints.clone(),
                16,
                leader_clock.clone(),
            ));
            let (mut c1, t1) = spawn_duplex_v2(handler1, metrics.clone());
            let set_ttl = rpc_v2(
                &mut c1,
                &data_req(
                    1,
                    7,
                    None,
                    DataCommand::Set {
                        key: ttl_key.clone(),
                        value: b("ephemeral"),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::RelativeMs(500),
                        return_prev: false,
                    },
                ),
                limits_v2(),
            )
            .await;
            let first_incr = rpc_v2(
                &mut c1,
                &data_req(2, 7, Some(tok), incr_op.clone()),
                limits_v2(),
            )
            .await;

            let log_idx_before = node
                .group_state_machine(7, leader1)
                .expect("leader1 sm")
                .view_v2()
                .await
                .last_applied
                .map(|id| id.index)
                .unwrap_or(0);

            // Advance only leader1 clock past expiry; followers stay at 1_000ms.
            leader_clock.set_ms(10_600);
            let read_barrier = rpc_v2(
                &mut c1,
                &data_req(
                    3,
                    7,
                    None,
                    DataCommand::Get {
                        key: ttl_key.clone(),
                    },
                ),
                limits_v2(),
            )
            .await;
            finish_duplex(c1, t1).await;

            let mut store1 = node.group_log_store(7, leader1).expect("leader1 log store");
            let entries = store1
                .try_get_log_entries((log_idx_before + 1)..)
                .await
                .expect("read WAL entries");
            let expire_batch_committed = entries.iter().any(|entry| {
                matches!(
                    &entry.payload,
                    EntryPayload::Normal(RaftCommand::ExpireBatch { keys, .. })
                        if keys.contains(&ttl_key)
                )
            });

            // Fail over shard 7 to a lagging-clock follower (SimClock = 1_000ms).
            node.group_raft(7, leader1)
                .expect("leader1 raft")
                .shutdown()
                .await
                .expect("shutdown leader1");
            let leader2 = wait_shard_leader(&node, 7, Some(leader1)).await;
            assert_ne!(leader2, leader1);

            let handler2 =
                Arc::new(node.data_plane_handler(leader2, endpoints, 16, follower_clock.clone()));
            let (mut c2, t2) = spawn_duplex_v2(handler2, metrics.clone());
            let inspect_after = rpc_v2(
                &mut c2,
                &data_req(
                    4,
                    7,
                    None,
                    DataCommand::Inspect {
                        key: ttl_key.clone(),
                    },
                ),
                limits_v2(),
            )
            .await;
            let get_after = rpc_v2(
                &mut c2,
                &data_req(
                    5,
                    7,
                    None,
                    DataCommand::Get {
                        key: ttl_key.clone(),
                    },
                ),
                limits_v2(),
            )
            .await;
            let exists_after = rpc_v2(
                &mut c2,
                &data_req(
                    6,
                    7,
                    None,
                    DataCommand::Exists {
                        key: ttl_key.clone(),
                    },
                ),
                limits_v2(),
            )
            .await;
            let pttl_after = rpc_v2(
                &mut c2,
                &data_req(7, 7, None, DataCommand::PTtl { key: ttl_key }),
                limits_v2(),
            )
            .await;
            let retry_incr =
                rpc_v2(&mut c2, &data_req(8, 7, Some(tok), incr_op), limits_v2()).await;
            let check_int = rpc_v2(
                &mut c2,
                &data_req(9, 7, None, DataCommand::GetInt { key: dedup_key }),
                limits_v2(),
            )
            .await;
            finish_duplex(c2, t2).await;

            let dedup_hits = node
                .group_state_machine(7, leader2)
                .expect("leader2 sm")
                .data_metrics()
                .await
                .dedup_hits;

            let ttl_expired_absent = set_ttl.status == Status::Ok
                && read_barrier.status == Status::Ok
                && read_barrier.payload == ResponsePayloadV2::Data(DataResponse::OptBytes(None))
                && inspect_after.payload == ResponsePayloadV2::Data(DataResponse::Entry(None))
                && get_after.payload == ResponsePayloadV2::Data(DataResponse::OptBytes(None))
                && exists_after.payload == ResponsePayloadV2::Data(DataResponse::Bool(false))
                && pttl_after.payload == ResponsePayloadV2::Data(DataResponse::Int(-2));
            let zombie_resurrected = !ttl_expired_absent;
            let dedup_replay_exact = first_incr.payload
                == ResponsePayloadV2::Data(DataResponse::Int(7))
                && retry_incr.payload == ResponsePayloadV2::Data(DataResponse::Int(7))
                && check_int.payload == ResponsePayloadV2::Data(DataResponse::OptInt(Some(7)));

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            node.shutdown();
            drop(root);

            ScenarioRow {
                ingress: "placement-multi-group",
                scenario,
                status: if ttl_expired_absent
                    && expire_batch_committed
                    && dedup_hits >= 1
                    && dedup_replay_exact
                {
                    "placement-ttl-barrier-and-dedup-ok"
                } else {
                    "placement-ttl-barrier-and-dedup-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected: false,
                state_unmutated: false,
                catalog_counters_unmutated: false,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent,
                zombie_resurrected,
                expire_batch_committed,
                dedup_hits,
                dedup_replay_exact,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "topology-pending-isolation" => {
            let (root, node) =
                start_placement_node("place-topo-pending", vec![7], Duration::from_secs(30)).await;
            let leader = wait_shard_leader(&node, 7, None).await;
            let state = node.committed_state().await.expect("committed catalog");
            let source_voters = state.placements[&7].voters;
            let incoming = [1u64, 2, 3, 4]
                .into_iter()
                .find(|id| !source_voters.contains(id))
                .expect("incoming standby");
            let mut target_voters = source_voters;
            target_voters[2] = incoming;
            target_voters.sort_unstable();

            let mv_resp = node
                .catalog()
                .submit(CatalogCommand::BeginMovement {
                    expected_epoch: state.placement_epoch,
                    operation_id: *b"nomos-place-mv01",
                    shard_id: 7,
                    target_voters,
                })
                .await
                .expect("begin movement");
            assert!(matches!(mv_resp, CatalogResponse::MovementAccepted { .. }));

            let handler1 =
                Arc::new(node.data_plane_handler(1, endpoints.clone(), 16, Arc::new(SystemClock)));
            let incoming_handler =
                Arc::new(node.data_plane_handler(incoming, endpoints, 16, Arc::new(SystemClock)));

            let (mut c1, t1) = spawn_duplex_v2(handler1.clone(), metrics.clone());
            let topo_ok_resp = rpc_v2(&mut c1, &topo_req(1, 0, None), limits_v2()).await;
            let mut bad_topo_wire =
                encode_request_v2(&topo_req(2, 0, None), limits_v2()).expect("encode topo");
            bad_topo_wire[21] = 7;
            let topo_bad_wire_resp = rpc_v2_raw(&mut c1, &bad_topo_wire, limits_v2()).await;
            finish_duplex(c1, t1).await;
            let topo_bad_direct_resp = handler1.handle_v2(topo_req(4, 7, None)).await;

            let (mut c2, t2) = spawn_duplex_v2(incoming_handler, metrics.clone());
            let incoming_get = rpc_v2(
                &mut c2,
                &data_req(
                    3,
                    7,
                    None,
                    DataCommand::Get {
                        key: key_for_shard(7, "place-pending-target"),
                    },
                ),
                limits_v2(),
            )
            .await;
            finish_duplex(c2, t2).await;

            let (topo_query_ok, topo_exposed) = match (&topo_ok_resp.status, &topo_ok_resp.payload)
            {
                (Status::Ok, ResponsePayloadV2::Topology(snap)) => {
                    let s7 = snap.shards.iter().find(|s| s.shard_id == 7);
                    let ok = snap.placement_epoch == state.placement_epoch
                        && snap.nodes.len() == 4
                        && s7.is_some_and(|s| {
                            s.voters == source_voters && s.leader_hint == Some(leader)
                        });
                    let exposed = s7
                        .is_none_or(|s| s.voters == target_voters || s.voters.contains(&incoming));
                    (ok, exposed)
                }
                _ => (false, true),
            };
            let incoming_served = !(incoming_get.status == Status::StaleRouteOrNotOwner
                && matches!(incoming_get.payload, ResponsePayloadV2::Redirect(_)));
            let pending_exposed = topo_exposed || incoming_served;
            let topo_bad_shard_rejected = topo_bad_wire_resp.status == Status::MalformedRequest
                && topo_bad_direct_resp.status == Status::MalformedRequest;

            let (v2_series_count, v2_json_key_count, v2_metrics_keys_match) =
                check_v2_metrics_series(&metrics, &baseline);
            node.shutdown();
            drop(root);

            ScenarioRow {
                ingress: "placement-multi-group",
                scenario,
                status: if topo_query_ok && topo_bad_shard_rejected && !pending_exposed {
                    "placement-topology-pending-isolated-ok"
                } else {
                    "placement-topology-pending-isolated-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected: false,
                state_unmutated: false,
                catalog_counters_unmutated: false,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok,
                topo_bad_shard_rejected,
                pending_exposed,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        "fixed-metrics-series" => {
            let (root, node) =
                start_placement_node("place-metrics", vec![0, 7], Duration::from_secs(5)).await;
            let leader0 = wait_shard_leader(&node, 0, None).await;
            let leader7 = wait_shard_leader(&node, 7, None).await;
            let state = node.committed_state().await.expect("committed catalog");
            let voters7 = state.placements[&7].voters;
            let standby = [1u64, 2, 3, 4]
                .into_iter()
                .find(|id| !voters7.contains(id))
                .expect("standby");

            let handler0 = Arc::new(node.data_plane_handler(
                leader0,
                endpoints.clone(),
                16,
                Arc::new(SystemClock),
            ));
            let handler7 = Arc::new(node.data_plane_handler(
                leader7,
                endpoints.clone(),
                16,
                Arc::new(SystemClock),
            ));
            let standby_handler =
                Arc::new(node.data_plane_handler(standby, endpoints, 16, Arc::new(SystemClock)));

            let (mut c0, t0) = spawn_duplex_v2(handler0.clone(), metrics.clone());
            for i in 0..12u64 {
                let k0 = key_for_shard(0, &format!("pm-churn0-{i}"));
                assert_eq!(
                    rpc_v2(
                        &mut c0,
                        &data_req(
                            1 + i,
                            0,
                            None,
                            DataCommand::Set {
                                key: k0,
                                value: b("v0"),
                                condition: SetCondition::Always,
                                ttl: TtlSpec::Keep,
                                return_prev: false,
                            }
                        ),
                        limits_v2()
                    )
                    .await
                    .status,
                    Status::Ok
                );
            }
            assert_eq!(
                rpc_v2(&mut c0, &topo_req(100, 0, None), limits_v2())
                    .await
                    .status,
                Status::Ok
            );
            finish_duplex(c0, t0).await;

            let (mut c7, t7) = spawn_duplex_v2(handler7.clone(), metrics.clone());
            assert_eq!(
                rpc_v1(
                    &mut c7,
                    &Request {
                        request_id: 200,
                        shard_id: 7,
                        body: RequestBody::Set {
                            key: key_for_shard(7, "pm-v1"),
                            value: b("v1"),
                        },
                    },
                    limits_v2().base
                )
                .await
                .status,
                Status::Ok
            );
            for i in 0..12u64 {
                let k7 = key_for_shard(7, &format!("pm-churn7-{i}"));
                assert_eq!(
                    rpc_v2(
                        &mut c7,
                        &data_req(
                            210 + i,
                            7,
                            None,
                            DataCommand::Set {
                                key: k7,
                                value: b("v7"),
                                condition: SetCondition::Always,
                                ttl: TtlSpec::Keep,
                                return_prev: false,
                            }
                        ),
                        limits_v2()
                    )
                    .await
                    .status,
                    Status::Ok
                );
            }
            let z_k = key_for_shard(7, "pm-zset");
            assert_eq!(
                rpc_v2(
                    &mut c7,
                    &data_req(
                        300,
                        7,
                        None,
                        DataCommand::ZAdd {
                            key: z_k.clone(),
                            options: ZAddOptions::default(),
                            items: vec![(TotalF64::new(1.5).unwrap(), b("m"))],
                        }
                    ),
                    limits_v2()
                )
                .await
                .status,
                Status::Ok
            );
            assert_eq!(
                rpc_v2(
                    &mut c7,
                    &data_req(301, 7, None, DataCommand::Incr { key: z_k.clone() }),
                    limits_v2()
                )
                .await
                .status,
                Status::DomainError
            );
            assert_eq!(
                rpc_v2(
                    &mut c7,
                    &data_req(302, 0, None, DataCommand::Get { key: z_k }),
                    limits_v2()
                )
                .await
                .status,
                Status::WrongShard
            );
            finish_duplex(c7, t7).await;

            let (mut cs, ts) = spawn_duplex_v2(standby_handler.clone(), metrics.clone());
            assert_eq!(
                rpc_v2(
                    &mut cs,
                    &data_req(
                        400,
                        7,
                        None,
                        DataCommand::Get {
                            key: key_for_shard(7, "pm-redir")
                        }
                    ),
                    limits_v2()
                )
                .await
                .status,
                Status::StaleRouteOrNotOwner
            );
            finish_duplex(cs, ts).await;

            let snap = metrics.snapshot();
            let (v2_series_count, v2_json_key_count, keys_ok) =
                check_v2_metrics_series(&metrics, &baseline);
            let ingress_ok = check_placement_ingress_series(&handler0.ingress_metrics())
                && check_placement_ingress_series(&handler7.ingress_metrics())
                && check_placement_ingress_series(&standby_handler.ingress_metrics());
            let counts_ok = snap.v1_frames_accepted == 1
                && snap.v2_frames_accepted >= 29
                && snap.v2_topology_completed == 1
                && snap.domain_errors == 1
                && snap.redirects_sent == 1;
            let pmetrics = node.metrics_snapshot().await.expect("placement metrics");
            let v2_metrics_keys_match =
                keys_ok && ingress_ok && counts_ok && pmetrics.shards.len() == 2;
            node.shutdown();
            drop(root);

            ScenarioRow {
                ingress: "placement-multi-group",
                scenario,
                status: if v2_metrics_keys_match {
                    "placement-fixed-metrics-24-ok"
                } else {
                    "placement-fixed-metrics-24-failed"
                },
                v1_ok: false,
                v2_ok: false,
                v1_strict_rejected_v2: false,
                wrong_shard_rejected: false,
                state_unmutated: false,
                catalog_counters_unmutated: false,
                redirect_status_ok: false,
                not_voter_redirected: false,
                not_leader_redirected: false,
                leader_hint: 0,
                endpoint_hint: String::new(),
                route_epoch: 0,
                follow_redirect_ok: false,
                ttl_expired_absent: false,
                zombie_resurrected: false,
                expire_batch_committed: false,
                dedup_hits: 0,
                dedup_replay_exact: false,
                topo_query_ok: false,
                topo_bad_shard_rejected: false,
                pending_exposed: false,
                v2_series_count,
                v2_json_key_count,
                v2_metrics_keys_match,
            }
        }
        other => panic!("unexpected placement-multi-group scenario: {other}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nomos_protocol_v2_ingress_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let ingresses = ["local-adapter", "placement-multi-group"];
    let scenarios = [
        "v1-v2-mux",
        "wrong-shard-first",
        "not-owner-or-leader-redirect",
        "ttl-barrier-and-dedup",
        "topology-pending-isolation",
        "fixed-metrics-series",
    ];
    let mut rows = Vec::with_capacity(ingresses.len() * scenarios.len());

    for ingress in ingresses {
        for scenario in scenarios {
            let row = match ingress {
                "local-adapter" => run_local_adapter(scenario).await,
                "placement-multi-group" => run_placement_multi_group(scenario).await,
                other => panic!("unexpected ingress: {other}"),
            };
            rows.push(row.to_edn());
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("protocol_v2_ingress.edn"), body)
        .expect("write protocol_v2_ingress.edn");
}
