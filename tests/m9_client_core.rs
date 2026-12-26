use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use homekv::client::{
    ClientConfig, ClientError, HomeKvClient, HomeKvClientMetricsSnapshot, IdempotencyMode,
    RedirectApplyOutcome, RetryPolicy, ShardRouteCache, SimClientTransport, SimFault,
    SimFaultProfile, TcpClientTransport,
};
use homekv::data_model::{
    Clock, DataCommand, DataError, DataModelLimits, DataResponse, DeleteCondition,
    IdempotencyToken, MutationResult, SetCondition, SimClock, TotalF64, TtlSpec, ZAddOptions,
};
use homekv::data_plane::{
    decode_prefix_versioned, decode_response_v2, encode_request_v2, CodecError, CodecLimits,
    CodecLimitsV2, FrameKind, Request, RequestPayloadV2, RequestV2, Status, TopologyNodeInfo,
    TopologyShardInfo, TopologySnapshot, FRAME_PREFIX_LEN, VERSION_V2,
};
use homekv::data_plane_adapter::ShardRequestHandler;
use homekv::data_plane_runtime::{
    serve_listener_v2_with_metrics, DataPlaneV2Metrics, HandlerResponse, HandlerResponseV2,
    RequestHandlerV2, RuntimeLimits,
};
use homekv::placement_node::{PlacementNode, PlacementNodeConfig};
use homekv::raft::{
    HomeKvRaftConfig, HomeKvStateMachine, RaftNode, RaftNodeId,
    DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
};
use homekv::raft_data_plane::ReplicatedShardRequestHandler;
use homekv::raft_network::HomeKvRaftNetworkFactory;
use homekv::raft_storage::{HomeKvRaftLogStore, RaftWalConfig};
use homekv::raft_transport::{BootstrapNode, TestLinkController, ThreeNodeBootstrap};
use homekv::routing::{RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};
use homekv::storage::{shard_for_key, ShardStore, LOGICAL_SHARD_COUNT};
use openraft::error::InitializeError;
use openraft::raft::Raft;
use openraft::{Config, ServerState, SnapshotPolicy};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Notify, Semaphore};

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);
static PORT_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "homekv-m9-client-core-{tag}-{}-{seq}-{nonce}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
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

fn full_topology(cluster_id: [u8; 16], epoch: u64, endpoints: &[(u64, &str)]) -> TopologySnapshot {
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

struct OutOfOrderHandler {
    gate_notify: Arc<Notify>,
    delayed_entered: Arc<AtomicUsize>,
    fast_completed: Arc<AtomicUsize>,
    expected_fast: usize,
}

#[async_trait]
impl RequestHandlerV2 for OutOfOrderHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        match request.payload {
            RequestPayloadV2::TopologyQuery { .. } => HandlerResponseV2::ok_topology(
                full_topology(*b"homekv-ooo-pipe0", 1, &[(1, "sim://ooo-1")]),
            ),
            RequestPayloadV2::Data(DataCommand::Get { key }) => {
                let key_str = String::from_utf8_lossy(&key);
                if key_str.starts_with("slow-") {
                    self.delayed_entered.fetch_add(1, Ordering::SeqCst);
                    loop {
                        let notified = self.gate_notify.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if self.fast_completed.load(Ordering::SeqCst) >= self.expected_fast {
                            break;
                        }
                        notified.await;
                    }
                } else {
                    let count = self.fast_completed.fetch_add(1, Ordering::SeqCst) + 1;
                    if count >= self.expected_fast {
                        self.gate_notify.notify_waiters();
                    }
                }
                HandlerResponseV2::ok_data(DataResponse::OptBytes(Some(key)))
            }
            _ => HandlerResponseV2::empty(Status::MalformedRequest),
        }
    }

    async fn handle_v1(&self, _request: Request) -> HandlerResponse {
        HandlerResponse::new(Status::MalformedRequest, Vec::new())
    }
}

#[tokio::test]
async fn test_01_concurrent_pipelining_out_of_order_responses_on_single_connection() {
    let clock = Arc::new(SimClock::new(1_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 101));
    let handler = Arc::new(OutOfOrderHandler {
        gate_notify: Arc::new(Notify::new()),
        delayed_entered: Arc::new(AtomicUsize::new(0)),
        fast_completed: Arc::new(AtomicUsize::new(0)),
        expected_fast: 16,
    });
    transport.register_endpoint("sim://ooo-1", handler.clone());

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://ooo-1".into()])
            .with_clock(clock)
            .with_max_in_flight_per_conn(64),
        transport.clone(),
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    let mut handles = Vec::with_capacity(32);
    for i in 0..32usize {
        let c = client.clone();
        let key = if i < 16 {
            format!("slow-{i}").into_bytes()
        } else {
            format!("fast-{i}").into_bytes()
        };
        handles.push(tokio::spawn(async move {
            let resp = c
                .execute_command(DataCommand::Get { key: key.clone() })
                .await
                .unwrap();
            assert_eq!(resp, DataResponse::OptBytes(Some(key)));
        }));
    }

    for h in handles {
        h.await.unwrap();
    }

    assert_eq!(handler.delayed_entered.load(Ordering::SeqCst), 16);
    assert_eq!(handler.fast_completed.load(Ordering::SeqCst), 16);
    assert_eq!(transport.connect_count("sim://ooo-1"), 1);

    let metrics = client.metrics();
    assert_eq!(metrics.active_connections, 1);
    assert_eq!(metrics.in_flight_requests, 0);
    assert_eq!(metrics.requests_total, 32);
    assert_eq!(metrics.requests_succeeded, 32);
    assert_eq!(metrics.requests_failed, 0);
}

struct CancelTestHandler {
    started_tx: mpsc::Sender<Vec<u8>>,
    release_cancelled: Arc<Notify>,
    released_flag: Arc<AtomicUsize>,
}

#[async_trait]
impl RequestHandlerV2 for CancelTestHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        match request.payload {
            RequestPayloadV2::TopologyQuery { .. } => HandlerResponseV2::ok_topology(
                full_topology(*b"homekv-cancel-01", 1, &[(1, "sim://cancel-1")]),
            ),
            RequestPayloadV2::Data(DataCommand::Get { key }) => {
                if key == b"cancel-me" {
                    let _ = self.started_tx.send(key.clone()).await;
                    loop {
                        let notified = self.release_cancelled.notified();
                        tokio::pin!(notified);
                        notified.as_mut().enable();
                        if self.released_flag.load(Ordering::SeqCst) > 0 {
                            break;
                        }
                        notified.await;
                    }
                    HandlerResponseV2::ok_data(DataResponse::OptBytes(Some(b("late-cancelled"))))
                } else {
                    HandlerResponseV2::ok_data(DataResponse::OptBytes(Some(key)))
                }
            }
            _ => HandlerResponseV2::empty(Status::MalformedRequest),
        }
    }

    async fn handle_v1(&self, _request: Request) -> HandlerResponse {
        HandlerResponse::new(Status::MalformedRequest, Vec::new())
    }
}

#[tokio::test]
async fn test_02_mid_request_future_drop_cleans_up_without_stream_corruption() {
    let clock = Arc::new(SimClock::new(2_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 202));
    let (started_tx, mut started_rx) = mpsc::channel(4);
    let release_cancelled = Arc::new(Notify::new());
    let released_flag = Arc::new(AtomicUsize::new(0));
    let handler = Arc::new(CancelTestHandler {
        started_tx,
        release_cancelled: release_cancelled.clone(),
        released_flag: released_flag.clone(),
    });
    transport.register_endpoint("sim://cancel-1", handler);

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://cancel-1".into()])
            .with_clock(clock)
            .with_max_in_flight_per_conn(4),
        transport.clone(),
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    let c_cancel = client.clone();
    let cancelled_task = tokio::spawn(async move {
        c_cancel
            .execute_command(DataCommand::Get {
                key: b("cancel-me"),
            })
            .await
    });

    assert_eq!(started_rx.recv().await, Some(b("cancel-me")));
    assert_eq!(client.metrics().in_flight_requests, 1);

    // Abort/drop the future while the response is still pending on the server.
    cancelled_task.abort();
    let _ = cancelled_task.await;

    // Wait a yield so InflightWaiterGuard drop finishes cleaning up.
    tokio::task::yield_now().await;
    assert_eq!(client.metrics().in_flight_requests, 0);

    // Sibling request succeeds while cancelled request is released onto the same wire.
    let sibling_a = client.execute_command(DataCommand::Get {
        key: b("sibling-before-release"),
    });
    let sibling_res = sibling_a.await.unwrap();
    assert_eq!(
        sibling_res,
        DataResponse::OptBytes(Some(b("sibling-before-release")))
    );

    // Now let the server emit the response frame for the cancelled request_id onto the stream!
    released_flag.store(1, Ordering::SeqCst);
    release_cancelled.notify_waiters();
    tokio::task::yield_now().await;

    // Subsequent requests on the EXACT SAME connection stay perfectly framed and uncorrupted.
    for i in 0..8 {
        let key = format!("after-cancel-{i}").into_bytes();
        let res = client
            .execute_command(DataCommand::Get { key: key.clone() })
            .await
            .unwrap();
        assert_eq!(res, DataResponse::OptBytes(Some(key)));
    }

    assert_eq!(transport.connect_count("sim://cancel-1"), 1);
    let m = client.metrics();
    assert_eq!(m.active_connections, 1);
    assert_eq!(m.in_flight_requests, 0);
    assert_eq!(m.requests_succeeded, 9);
}

struct BackpressureHandler {
    started_tx: mpsc::Sender<u64>,
    release: Arc<Semaphore>,
}

#[async_trait]
impl RequestHandlerV2 for BackpressureHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        match request.payload {
            RequestPayloadV2::TopologyQuery { .. } => HandlerResponseV2::ok_topology(
                full_topology(*b"homekv-bp-000001", 1, &[(1, "sim://bp-1")]),
            ),
            RequestPayloadV2::Data(_) => {
                let _ = self.started_tx.send(request.request_id).await;
                let permit = self.release.acquire().await.unwrap();
                permit.forget();
                HandlerResponseV2::ok_data(DataResponse::Bool(true))
            }
            RequestPayloadV2::ShardScan(_) => {
                HandlerResponseV2::ok_shard_scan(homekv::data_plane::ShardScanPage {
                    entries: Vec::new(),
                    next_start_key: None,
                })
            }
        }
    }

    async fn handle_v1(&self, _request: Request) -> HandlerResponse {
        HandlerResponse::new(Status::MalformedRequest, Vec::new())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_03_bounded_max_in_flight_per_conn_backpressure() {
    let clock = Arc::new(SimClock::new(3_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 303));
    let (started_tx, mut started_rx) = mpsc::channel(8);
    let release = Arc::new(Semaphore::new(0));
    transport.register_endpoint(
        "sim://bp-1",
        Arc::new(BackpressureHandler {
            started_tx,
            release: release.clone(),
        }),
    );

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://bp-1".into()])
            .with_clock(clock)
            .with_max_in_flight_per_conn(2),
        transport.clone(),
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    let mut tasks = Vec::new();
    for i in 0..3 {
        let c = client.clone();
        tasks.push(tokio::spawn(async move {
            c.execute_command(DataCommand::Exists {
                key: format!("bp-key-{i}").into_bytes(),
            })
            .await
            .unwrap()
        }));
    }

    assert!(started_rx.recv().await.is_some());
    assert!(started_rx.recv().await.is_some());
    // 3rd request must stay blocked behind client semaphore while 2 permits are held.
    assert!(
        tokio::time::timeout(Duration::from_millis(60), started_rx.recv())
            .await
            .is_err()
    );
    assert_eq!(client.metrics().in_flight_requests, 2);

    release.add_permits(1);
    assert!(started_rx.recv().await.is_some());
    release.add_permits(2);

    for t in tasks {
        assert_eq!(t.await.unwrap(), DataResponse::Bool(true));
    }
    assert_eq!(client.metrics().in_flight_requests, 0);
    assert_eq!(transport.connect_count("sim://bp-1"), 1);
}

#[tokio::test]
async fn test_04_connection_eof_and_truncated_response_drain_and_reconnect_lazily() {
    let clock = Arc::new(SimClock::new(4_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 404));
    let store = ShardStore::spawn_with_clock(16, clock.clone());
    let snap = full_topology(*b"homekv-eof-00001", 1, &[(1, "sim://eof-1")]);
    let handler = Arc::new(ShardRequestHandler::local(store.clone()).with_topology(snap));
    transport.register_endpoint("sim://eof-1", handler);

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://eof-1".into()])
            .with_clock(clock)
            .with_retry_policy(RetryPolicy {
                max_attempts: 4,
                base_backoff_ms: 5,
                max_backoff_ms: 20,
                per_attempt_timeout_ms: 1_000,
                request_timeout_ms: 5_000,
            }),
        transport.clone(),
    )
    .unwrap();

    // Establish initial connection.
    assert_eq!(
        client
            .execute_command(DataCommand::Set {
                key: b("eof-k1"),
                value: b("v1"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            })
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );
    assert_eq!(transport.connect_count("sim://eof-1"), 1);
    assert_eq!(client.metrics().active_connections, 1);

    // Truncate mid-prefix (keep_bytes: 6 < 12) -> forces UnexpectedEof, drains waiters, reconnects lazily.
    transport.queue_data_fault(
        "sim://eof-1",
        SimFault::TruncateResponseAndReset { keep_bytes: 6 },
    );
    let r1 = client
        .execute_command(DataCommand::Get { key: b("eof-k1") })
        .await
        .unwrap();
    assert_eq!(r1, DataResponse::OptBytes(Some(b("v1"))));
    assert_eq!(transport.connect_count("sim://eof-1"), 2);

    // Truncate mid-body (keep_bytes: 16 > 12, < total frame) -> forces body UnexpectedEof and reconnects lazily.
    transport.queue_data_fault(
        "sim://eof-1",
        SimFault::TruncateResponseAndReset { keep_bytes: 16 },
    );
    let r2 = client
        .execute_command(DataCommand::Get { key: b("eof-k1") })
        .await
        .unwrap();
    assert_eq!(r2, DataResponse::OptBytes(Some(b("v1"))));
    assert_eq!(transport.connect_count("sim://eof-1"), 3);

    // Force an abrupt EOF on an idle connection and ensure next request recovers cleanly.
    transport.reset_endpoint_connections("sim://eof-1");
    tokio::task::yield_now().await;
    let r3 = client
        .execute_command(DataCommand::Get { key: b("eof-k1") })
        .await
        .unwrap();
    assert_eq!(r3, DataResponse::OptBytes(Some(b("v1"))));

    // Concurrent in-flight waiters with TruncateResponseAndReset drain cleanly and all succeed via lazy reconnect.
    transport.queue_data_fault(
        "sim://eof-1",
        SimFault::TruncateResponseAndReset { keep_bytes: 0 },
    );
    let mut concurrent = Vec::new();
    for _ in 0..8 {
        let c = client.clone();
        concurrent.push(tokio::spawn(async move {
            c.execute_command(DataCommand::Get { key: b("eof-k1") })
                .await
                .unwrap()
        }));
    }
    for task in concurrent {
        assert_eq!(task.await.unwrap(), DataResponse::OptBytes(Some(b("v1"))));
    }

    let m = client.metrics();
    assert!(m.retries_transport >= 3);
    assert_eq!(m.in_flight_requests, 0);
    assert_eq!(m.active_connections, 1);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_05_coalesced_cold_start_topology_query_hydration() {
    let clock = Arc::new(SimClock::new(5_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 505));
    let store = ShardStore::spawn_with_clock(32, clock.clone());
    let snap = full_topology(*b"homekv-coalesce1", 1, &[(1, "sim://coal-1")]);
    let handler = Arc::new(ShardRequestHandler::local(store.clone()).with_topology(snap));
    transport.register_endpoint("sim://coal-1", handler);

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://coal-1".into()]).with_clock(clock),
        transport.clone(),
    )
    .unwrap();
    assert_eq!(client.metrics().topology_refreshes, 0);
    assert_eq!(client.metrics().active_connections, 0);

    let mut tasks = Vec::with_capacity(32);
    for i in 0..32u32 {
        let c = client.clone();
        tasks.push(tokio::spawn(async move {
            c.execute_command(DataCommand::Get {
                key: format!("cold-key-{i}").into_bytes(),
            })
            .await
            .unwrap()
        }));
    }

    for t in tasks {
        assert_eq!(t.await.unwrap(), DataResponse::OptBytes(None));
    }

    let m = client.metrics();
    assert_eq!(m.topology_refreshes, 1);
    assert_eq!(m.active_connections, 1);
    assert_eq!(m.requests_total, 32);
    assert_eq!(m.requests_succeeded, 32);
    assert_eq!(transport.connect_count("sim://coal-1"), 1);
    store.shutdown().await.unwrap();
}

#[test]
fn test_06_monotonic_shard_route_cache_and_same_epoch_voter_rotation() {
    let mut cache = ShardRouteCache::new(vec!["ep1".into(), "ep2".into(), "ep3".into()]);
    let snap2 = full_topology(
        *b"homekv-route-002",
        2,
        &[(1, "ep1"), (2, "ep2"), (3, "ep3")],
    );
    cache.apply_topology(snap2);
    let r = cache.get(7).unwrap();
    assert_eq!(r.epoch, 2);
    assert_eq!(r.leader_hint, Some(1));
    assert_eq!(r.target_endpoint, "ep1");
    assert_eq!(r.voter_endpoints, vec!["ep1", "ep2", "ep3"]);

    // Stale TopologySnapshot (epoch 1 < cached 2) must be strictly ignored.
    let stale_snap = full_topology(
        *b"homekv-route-002",
        1,
        &[(2, "ep2"), (3, "ep3"), (1, "ep1")],
    );
    cache.apply_topology(stale_snap);
    assert_eq!(cache.get(7).unwrap().epoch, 2);
    assert_eq!(cache.get(7).unwrap().target_endpoint, "ep1");

    // Stale lower-epoch RouteRedirect must be ignored.
    assert_eq!(
        cache.apply_redirect(
            7,
            "ep1",
            &RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: 1,
                leader_hint: Some(2),
                endpoint_hint: Some("ep2".into()),
            }
        ),
        RedirectApplyOutcome::IgnoredStale
    );
    assert_eq!(cache.get(7).unwrap().epoch, 2);
    assert_eq!(cache.get(7).unwrap().target_endpoint, "ep1");

    // Same-epoch self-redirect (ep1 -> ep1) must rotate to another voter instead of looping!
    assert_eq!(
        cache.apply_redirect(
            7,
            "ep1",
            &RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: 2,
                leader_hint: Some(1),
                endpoint_hint: Some("ep1".into()),
            }
        ),
        RedirectApplyOutcome::RotatedVoter
    );
    assert_eq!(cache.get(7).unwrap().target_endpoint, "ep2");

    // Same-epoch valid redirect to ep3 updates cleanly.
    assert_eq!(
        cache.apply_redirect(
            7,
            "ep2",
            &RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: 2,
                leader_hint: Some(3),
                endpoint_hint: Some("ep3".into()),
            }
        ),
        RedirectApplyOutcome::Updated
    );
    assert_eq!(cache.get(7).unwrap().target_endpoint, "ep3");
    assert_eq!(cache.get(7).unwrap().leader_hint, Some(3));

    // Higher-epoch redirect advances epoch & leader_hint.
    assert_eq!(
        cache.apply_redirect(
            7,
            "ep3",
            &RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: 5,
                leader_hint: Some(2),
                endpoint_hint: Some("ep2".into()),
            }
        ),
        RedirectApplyOutcome::Updated
    );
    let advanced = cache.get(7).unwrap();
    assert_eq!(advanced.epoch, 5);
    assert_eq!(advanced.leader_hint, Some(2));
    assert_eq!(advanced.target_endpoint, "ep2");

    // Stale redirect from epoch 4 is ignored after epoch 5.
    assert_eq!(
        cache.apply_redirect(
            7,
            "ep2",
            &RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: 4,
                leader_hint: Some(1),
                endpoint_hint: Some("ep1".into()),
            }
        ),
        RedirectApplyOutcome::IgnoredStale
    );
    assert_eq!(cache.get(7).unwrap().epoch, 5);
    assert_eq!(cache.get(7).unwrap().target_endpoint, "ep2");
}

#[tokio::test]
async fn test_07_single_node_local_handler_fallback_when_topology_unavailable() {
    let clock = Arc::new(SimClock::new(7_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 707));
    let store = ShardStore::spawn_with_clock(16, clock.clone());
    // ShardRequestHandler::local WITHOUT .with_topology() returns ClosedOrUnavailable for TopologyQuery.
    let handler = Arc::new(ShardRequestHandler::local(store.clone()).with_clock(clock.clone()));
    transport.register_endpoint("sim://local-only", handler);

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://local-only".into()]).with_clock(clock),
        transport.clone(),
    )
    .unwrap();

    assert_eq!(
        client
            .execute_command(DataCommand::Set {
                key: b("single-node-k"),
                value: b("ok"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            })
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );
    assert_eq!(
        client
            .execute_command(DataCommand::Get {
                key: b("single-node-k"),
            })
            .await
            .unwrap(),
        DataResponse::OptBytes(Some(b("ok")))
    );
    assert_eq!(
        client
            .execute_command(DataCommand::Incr {
                key: b("single-node-cnt"),
            })
            .await
            .unwrap(),
        DataResponse::Int(1)
    );

    let m = client.metrics();
    assert_eq!(m.topology_refreshes, 1);
    assert_eq!(m.requests_succeeded, 3);
    assert_eq!(m.retries_total, 0);
    store.shutdown().await.unwrap();
}

type RecordedTokens = Arc<Mutex<Vec<(u64, Option<IdempotencyToken>)>>>;

struct TokenRecorderHandler {
    inner: Arc<dyn RequestHandlerV2>,
    recorded_tokens: RecordedTokens,
}

#[async_trait]
impl RequestHandlerV2 for TokenRecorderHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        if matches!(request.payload, RequestPayloadV2::Data(_)) {
            self.recorded_tokens
                .lock()
                .unwrap()
                .push((request.request_id, request.token));
        }
        self.inner.handle_v2(request).await
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.inner.handle_v1(request).await
    }
}

#[tokio::test]
async fn test_08_default_non_idempotent_drop_response_and_reset_reuses_token_executes_once() {
    let clock = Arc::new(SimClock::new(8_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 808));
    let store = ShardStore::spawn_with_clock(16, clock.clone());
    let snap = full_topology(*b"homekv-dedup-008", 1, &[(1, "sim://dedup-1")]);
    let inner = Arc::new(
        ShardRequestHandler::local(store.clone())
            .with_clock(clock.clone())
            .with_topology(snap),
    );
    let recorded = Arc::new(Mutex::new(Vec::new()));
    transport.register_endpoint(
        "sim://dedup-1",
        Arc::new(TokenRecorderHandler {
            inner,
            recorded_tokens: recorded.clone(),
        }),
    );

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://dedup-1".into()])
            .with_clock(clock)
            .with_client_id(0xDEAD_BEEF_0008),
        transport.clone(),
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    // 1. Incr with DropResponseAndReset -> retried with exact same (client_id, seq_no) -> returns 1!
    let k_incr = b("dedup-incr");
    transport.queue_data_fault("sim://dedup-1", SimFault::DropResponseAndReset);
    let r_incr = client
        .execute_command(DataCommand::Incr {
            key: k_incr.clone(),
        })
        .await
        .unwrap();
    assert_eq!(r_incr, DataResponse::Int(1));

    // 2. Set(IfVersion(1)) after priming version 1 -> two consecutive DropResponseAndReset faults!
    let k_cas = b("dedup-cas");
    assert_eq!(
        client
            .execute_command(DataCommand::Set {
                key: k_cas.clone(),
                value: b("v1"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            })
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );
    transport.queue_data_fault("sim://dedup-1", SimFault::DropResponseAndReset);
    transport.queue_data_fault("sim://dedup-1", SimFault::DropResponseAndReset);
    let r_cas = client
        .execute_command(DataCommand::Set {
            key: k_cas.clone(),
            value: b("v2"),
            condition: SetCondition::IfVersion(1),
            ttl: TtlSpec::Keep,
            return_prev: true,
        })
        .await
        .unwrap();
    assert_eq!(
        r_cas,
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 2,
            prev_value: Some(homekv::data_model::DataValue::Bytes(b("v1"))),
        })
    );

    // 3. LPop after pushing 2 elements -> DropResponseAndReset -> pops only "a" once (leaves "b")!
    let k_list = b("dedup-list");
    client
        .execute_command(DataCommand::RPush {
            key: k_list.clone(),
            values: vec![b("a"), b("b")],
        })
        .await
        .unwrap();
    transport.queue_data_fault("sim://dedup-1", SimFault::DropResponseAndReset);
    let r_pop = client
        .execute_command(DataCommand::LPop {
            key: k_list.clone(),
            count: 1,
        })
        .await
        .unwrap();
    assert_eq!(r_pop, DataResponse::BytesList(vec![b("a")]));
    assert_eq!(
        client
            .execute_command(DataCommand::LRange {
                key: k_list.clone(),
                start: 0,
                stop: -1,
            })
            .await
            .unwrap(),
        DataResponse::BytesList(vec![b("b")])
    );

    // Inspect recorded tokens: Incr had 2 attempts with identical token, CAS had 3 attempts with identical token, LPop had 2 attempts with identical token.
    let tokens = recorded.lock().unwrap().clone();
    assert_eq!(
        tokens[0].1,
        Some(IdempotencyToken {
            client_id: 0xDEAD_BEEF_0008,
            seq_no: 1
        })
    );
    assert_eq!(
        tokens[1].1,
        Some(IdempotencyToken {
            client_id: 0xDEAD_BEEF_0008,
            seq_no: 1
        })
    );
    assert_eq!(tokens[2].1, None); // Set(Always)
    assert_eq!(
        tokens[3].1,
        Some(IdempotencyToken {
            client_id: 0xDEAD_BEEF_0008,
            seq_no: 2
        })
    );
    assert_eq!(
        tokens[4].1,
        Some(IdempotencyToken {
            client_id: 0xDEAD_BEEF_0008,
            seq_no: 2
        })
    );
    assert_eq!(
        tokens[5].1,
        Some(IdempotencyToken {
            client_id: 0xDEAD_BEEF_0008,
            seq_no: 2
        })
    );
    assert_eq!(
        tokens[6].1,
        Some(IdempotencyToken {
            client_id: 0xDEAD_BEEF_0008,
            seq_no: 3
        })
    );
    assert_eq!(
        tokens[7].1,
        Some(IdempotencyToken {
            client_id: 0xDEAD_BEEF_0008,
            seq_no: 4
        })
    );
    assert_eq!(
        tokens[8].1,
        Some(IdempotencyToken {
            client_id: 0xDEAD_BEEF_0008,
            seq_no: 4
        })
    );

    let m = client.metrics();
    assert_eq!(m.idempotency_tokens_minted, 4);
    assert_eq!(m.retries_transport, 4);
    assert_eq!(
        store
            .metrics_v2_on_shard(shard_for_key(&k_incr).as_u16())
            .await
            .unwrap()
            .dedup_hits
            + store
                .metrics_v2_on_shard(shard_for_key(&k_cas).as_u16())
                .await
                .unwrap()
                .dedup_hits
            + store
                .metrics_v2_on_shard(shard_for_key(&k_list).as_u16())
                .await
                .unwrap()
                .dedup_hits,
        4
    );

    store.shutdown().await.unwrap();
}

struct LiveStreamTimeoutHandler {
    inner: Arc<ShardRequestHandler>,
    incr_started_tx: mpsc::Sender<()>,
    allow_incr: Arc<AtomicUsize>,
    release_incr: Arc<Notify>,
}

#[async_trait]
impl RequestHandlerV2 for LiveStreamTimeoutHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        if let RequestPayloadV2::Data(DataCommand::Incr { .. }) = &request.payload {
            let _ = self.incr_started_tx.send(()).await;
            loop {
                let notified = self.release_incr.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.allow_incr.load(Ordering::SeqCst) > 0 {
                    break;
                }
                notified.await;
            }
        }
        self.inner.handle_v2(request).await
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.inner.handle_v1(request).await
    }
}

#[tokio::test]
async fn test_09_sim_drop_response_and_timeout_retries_incr_while_sibling_succeeds_on_live_stream()
{
    let clock = Arc::new(SimClock::new(10_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 909));
    let store = ShardStore::spawn_with_clock(16, clock.clone());
    let snap = full_topology(*b"homekv-vto-00009", 1, &[(1, "sim://vto-1")]);
    let inner = Arc::new(
        ShardRequestHandler::local(store.clone())
            .with_clock(clock.clone())
            .with_topology(snap),
    );
    let (incr_started_tx, mut incr_started_rx) = mpsc::channel(4);
    let allow_incr = Arc::new(AtomicUsize::new(0));
    let release_incr = Arc::new(Notify::new());
    transport.register_endpoint(
        "sim://vto-1",
        Arc::new(LiveStreamTimeoutHandler {
            inner,
            incr_started_tx,
            allow_incr: allow_incr.clone(),
            release_incr: release_incr.clone(),
        }),
    );

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://vto-1".into()])
            .with_clock(clock.clone())
            .with_retry_policy(RetryPolicy {
                max_attempts: 4,
                base_backoff_ms: 5,
                max_backoff_ms: 20,
                per_attempt_timeout_ms: 2_000,
                request_timeout_ms: 10_000,
            }),
        transport.clone(),
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    // Start Incr on the live stream (blocks at handler until explicitly released).
    let k_incr = b("vto-incr");
    let c_incr = client.clone();
    let incr_task = tokio::spawn({
        let k = k_incr.clone();
        async move { c_incr.execute_command(DataCommand::Incr { key: k }).await }
    });

    assert_eq!(incr_started_rx.recv().await, Some(()));

    // Sibling Get executes and completes on the EXACT SAME live stream BEFORE Incr responds.
    let sib1 = client
        .execute_command(DataCommand::Get {
            key: b("vto-sibling-1"),
        })
        .await
        .unwrap();
    assert_eq!(sib1, DataResponse::OptBytes(None));

    // Now queue DropResponseAndTimeout for the Incr response, then allow Incr to proceed!
    transport.queue_data_fault(
        "sim://vto-1",
        SimFault::DropResponseAndTimeout { advance_ms: 2_500 },
    );
    allow_incr.store(1, Ordering::SeqCst);
    release_incr.notify_waiters();

    // Incr attempt 1 virtually times out at SimClock >= 12_000, retries on the SAME live stream with identical token, and returns 1!
    let incr_res = incr_task.await.unwrap().unwrap();
    assert_eq!(incr_res, DataResponse::Int(1));

    // Another sibling request on the exact same connection succeeds with zero reconnects!
    let sib2 = client
        .execute_command(DataCommand::Get {
            key: b("vto-sibling-2"),
        })
        .await
        .unwrap();
    assert_eq!(sib2, DataResponse::OptBytes(None));

    assert_eq!(transport.connect_count("sim://vto-1"), 1);
    let m = client.metrics();
    assert_eq!(m.active_connections, 1);
    assert_eq!(m.retries_transport, 1);
    assert_eq!(m.idempotency_tokens_minted, 1);
    assert!(clock.now_ms() >= 12_500);
    assert_eq!(
        store
            .metrics_v2_on_shard(shard_for_key(&k_incr).as_u16())
            .await
            .unwrap()
            .dedup_hits,
        1
    );

    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_10_idempotency_mode_all_writes_attaches_to_all_writes_never_get() {
    let clock = Arc::new(SimClock::new(10_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 1010));
    let store = ShardStore::spawn_with_clock(16, clock.clone());
    let snap = full_topology(*b"homekv-allw-0010", 1, &[(1, "sim://allw-1")]);
    let inner = Arc::new(
        ShardRequestHandler::local(store.clone())
            .with_clock(clock.clone())
            .with_topology(snap),
    );
    let recorded = Arc::new(Mutex::new(Vec::new()));
    transport.register_endpoint(
        "sim://allw-1",
        Arc::new(TokenRecorderHandler {
            inner,
            recorded_tokens: recorded.clone(),
        }),
    );

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://allw-1".into()])
            .with_clock(clock)
            .with_idempotency_mode(IdempotencyMode::AllWrites)
            .with_client_id(777)
            .with_initial_seq_no(10),
        transport,
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    client
        .execute_command(DataCommand::Set {
            key: b("aw-set"),
            value: b("v"),
            condition: SetCondition::Always,
            ttl: TtlSpec::Keep,
            return_prev: false,
        })
        .await
        .unwrap();
    client
        .execute_command(DataCommand::HSet {
            key: b("aw-hash"),
            entries: vec![(b("f"), b("1"))],
        })
        .await
        .unwrap();
    client
        .execute_command(DataCommand::Del {
            key: b("aw-set"),
            condition: DeleteCondition::Always,
            return_prev: false,
        })
        .await
        .unwrap();
    client
        .execute_command(DataCommand::Get { key: b("aw-set") })
        .await
        .unwrap();

    let tokens = recorded.lock().unwrap().clone();
    assert_eq!(tokens.len(), 4);
    assert_eq!(
        tokens[0].1,
        Some(IdempotencyToken {
            client_id: 777,
            seq_no: 10
        })
    );
    assert_eq!(
        tokens[1].1,
        Some(IdempotencyToken {
            client_id: 777,
            seq_no: 11
        })
    );
    assert_eq!(
        tokens[2].1,
        Some(IdempotencyToken {
            client_id: 777,
            seq_no: 12
        })
    );
    assert_eq!(tokens[3].1, None);
    assert_eq!(client.metrics().idempotency_tokens_minted, 3);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_11_idempotency_disabled_fails_closed_ambiguous_outcome_on_incr_allows_get_and_set() {
    let clock = Arc::new(SimClock::new(11_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 1111));
    let store = ShardStore::spawn_with_clock(16, clock.clone());
    let snap = full_topology(*b"homekv-dis-00011", 1, &[(1, "sim://dis-1")]);
    let handler = Arc::new(
        ShardRequestHandler::local(store.clone())
            .with_clock(clock.clone())
            .with_topology(snap),
    );
    transport.register_endpoint("sim://dis-1", handler);

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://dis-1".into()])
            .with_clock(clock)
            .with_idempotency_mode(IdempotencyMode::Disabled),
        transport.clone(),
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    // Post-send DropResponseAndReset on Incr without token MUST fail closed with AmbiguousOutcome (0 retries).
    let k_incr = b("dis-incr");
    transport.queue_data_fault("sim://dis-1", SimFault::DropResponseAndReset);
    let err = client
        .execute_command(DataCommand::Incr {
            key: k_incr.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(err, ClientError::AmbiguousOutcome);
    assert_eq!(client.metrics().retries_total, 0);
    assert_eq!(client.metrics().requests_failed, 1);

    // Server did apply Incr once (value == 1).
    let read_val = client
        .execute_command(DataCommand::GetInt { key: k_incr })
        .await
        .unwrap();
    assert_eq!(read_val, DataResponse::OptInt(Some(1)));

    // Get and Set(Always) ARE safely retried even under IdempotencyMode::Disabled!
    transport.queue_data_fault("sim://dis-1", SimFault::DropResponseAndReset);
    assert_eq!(
        client
            .execute_command(DataCommand::Set {
                key: b("dis-safe"),
                value: b("ok"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            })
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 2,
            prev_value: None,
        })
    );

    transport.queue_data_fault("sim://dis-1", SimFault::DropResponseAndReset);
    assert_eq!(
        client
            .execute_command(DataCommand::Get { key: b("dis-safe") })
            .await
            .unwrap(),
        DataResponse::OptBytes(Some(b("ok")))
    );
    assert_eq!(client.metrics().retries_transport, 2);
    assert_eq!(client.metrics().idempotency_tokens_minted, 0);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_12_pre_send_connect_failure_rotates_to_healthy_seed_even_when_disabled() {
    let clock = Arc::new(SimClock::new(12_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 1212));
    let store = ShardStore::spawn_with_clock(16, clock.clone());
    let snap = full_topology(
        *b"homekv-part-0012",
        1,
        &[
            (1, "sim://part-1"),
            (2, "sim://part-2"),
            (3, "sim://part-3"),
        ],
    );
    let handler = Arc::new(
        ShardRequestHandler::local(store.clone())
            .with_clock(clock.clone())
            .with_topology(snap),
    );
    transport.register_endpoint("sim://part-1", handler.clone());
    transport.register_endpoint("sim://part-2", handler.clone());
    transport.register_endpoint("sim://part-3", handler);

    // Case A: Cold start where part-1 is partitioned before connect.
    transport.partition_endpoint("sim://part-1", true);
    let cold_client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://part-1".into(), "sim://part-2".into()])
            .with_clock(clock.clone())
            .with_idempotency_mode(IdempotencyMode::Disabled),
        transport.clone(),
    )
    .unwrap();
    assert_eq!(
        cold_client
            .execute_command(DataCommand::Incr {
                key: b("part-cold-k"),
            })
            .await
            .unwrap(),
        DataResponse::Int(1)
    );

    // Case B: Warm cache points to part-1 (idle/unopened or partitioned before send) -> pre-send connect failure rotates safely under Disabled!
    transport.partition_endpoint("sim://part-1", false);
    let warm_client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://part-1".into(), "sim://part-2".into()])
            .with_clock(clock)
            .with_idempotency_mode(IdempotencyMode::Disabled),
        transport.clone(),
    )
    .unwrap();
    warm_client.refresh_topology(None).await.unwrap();
    // Ensure cached route targets part-1 (leader_hint = 1), then close & partition part-1 before Incr.
    let key = b("part-warm-k");
    assert_eq!(
        warm_client
            .cached_route(shard_for_key(&key).as_u16())
            .unwrap()
            .target_endpoint,
        "sim://part-1"
    );
    transport.partition_endpoint("sim://part-1", true);
    tokio::task::yield_now().await;

    let res = warm_client
        .execute_command(DataCommand::Incr { key })
        .await
        .unwrap();
    assert_eq!(res, DataResponse::Int(1));
    assert_eq!(warm_client.metrics().retries_transport, 1);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_13_fast_fail_domain_errors_zero_retries() {
    let clock = Arc::new(SimClock::new(13_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 1313));
    let limits = DataModelLimits {
        max_value_bytes: 24,
        ..DataModelLimits::default()
    };
    let store = ShardStore::spawn_with_config(16, limits, clock.clone());
    let snap = full_topology(*b"homekv-domerr-13", 1, &[(1, "sim://domerr-1")]);
    let handler = Arc::new(
        ShardRequestHandler::local(store.clone())
            .with_clock(clock.clone())
            .with_topology(snap),
    );
    transport.register_endpoint("sim://domerr-1", handler);

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://domerr-1".into()]).with_clock(clock),
        transport,
    )
    .unwrap();

    // 1. WrongType
    client
        .execute_command(DataCommand::Set {
            key: b("de-wrong-type"),
            value: b("not-an-integer"),
            condition: SetCondition::Always,
            ttl: TtlSpec::Keep,
            return_prev: false,
        })
        .await
        .unwrap();
    assert_eq!(
        client
            .execute_command(DataCommand::Incr {
                key: b("de-wrong-type"),
            })
            .await
            .unwrap_err(),
        ClientError::Data(DataError::WrongType)
    );

    // 2. IntegerOverflow
    client
        .execute_command(DataCommand::Set {
            key: b("de-overflow"),
            value: i64::MAX.to_string().into_bytes(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Keep,
            return_prev: false,
        })
        .await
        .unwrap();
    assert_eq!(
        client
            .execute_command(DataCommand::Incr {
                key: b("de-overflow"),
            })
            .await
            .unwrap_err(),
        ClientError::Data(DataError::IntegerOverflow)
    );

    // 3. IdempotencyConflict (same token reused for different payload on same shard)
    let shard = 7u16;
    let k1 = key_for_shard(shard, "de-idem-a");
    let k2 = key_for_shard(shard, "de-idem-b");
    let tok = client.next_idempotency_token();
    client
        .execute_command_with_token(DataCommand::Incr { key: k1 }, Some(tok))
        .await
        .unwrap();
    assert_eq!(
        client
            .execute_command_with_token(DataCommand::Incr { key: k2 }, Some(tok))
            .await
            .unwrap_err(),
        ClientError::Data(DataError::IdempotencyConflict)
    );

    // 4. LimitExceeded
    let limit_err = client
        .execute_command(DataCommand::Set {
            key: b("de-limit"),
            value: vec![b'x'; 32],
            condition: SetCondition::Always,
            ttl: TtlSpec::Keep,
            return_prev: false,
        })
        .await
        .unwrap_err();
    assert!(matches!(
        limit_err,
        ClientError::Data(DataError::LimitExceeded(_))
    ));

    let m = client.metrics();
    assert_eq!(m.retries_total, 0);
    assert_eq!(m.domain_errors_received, 4);
    assert_eq!(m.requests_failed, 4);
    store.shutdown().await.unwrap();
}

struct ScriptedStatusHandler {
    statuses: Mutex<VecDeque<Status>>,
}

#[async_trait]
impl RequestHandlerV2 for ScriptedStatusHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        match request.payload {
            RequestPayloadV2::TopologyQuery { .. } => HandlerResponseV2::ok_topology(
                full_topology(*b"homekv-proto-014", 1, &[(1, "sim://proto-1")]),
            ),
            RequestPayloadV2::Data(_) => {
                let status = self
                    .statuses
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or(Status::InternalError);
                HandlerResponseV2::empty(status)
            }
            RequestPayloadV2::ShardScan(_) => HandlerResponseV2::empty(Status::MalformedRequest),
        }
    }

    async fn handle_v1(&self, _request: Request) -> HandlerResponse {
        HandlerResponse::new(Status::MalformedRequest, Vec::new())
    }
}

#[tokio::test]
async fn test_14_fast_fail_protocol_and_codec_errors_zero_retries() {
    let clock = Arc::new(SimClock::new(14_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 1414));
    transport.register_endpoint(
        "sim://proto-1",
        Arc::new(ScriptedStatusHandler {
            statuses: Mutex::new(VecDeque::from([
                Status::WrongShard,
                Status::MalformedRequest,
                Status::UnsupportedVersion,
            ])),
        }),
    );

    let codec_limits = CodecLimitsV2::from(CodecLimits {
        max_key: 16,
        ..CodecLimits::default()
    });
    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://proto-1".into()])
            .with_clock(clock)
            .with_codec_limits(codec_limits),
        transport,
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    assert_eq!(
        client
            .execute_command(DataCommand::Get { key: b("k1") })
            .await
            .unwrap_err(),
        ClientError::Protocol(Status::WrongShard)
    );
    assert_eq!(
        client
            .execute_command(DataCommand::Get { key: b("k2") })
            .await
            .unwrap_err(),
        ClientError::Protocol(Status::MalformedRequest)
    );
    assert_eq!(
        client
            .execute_command(DataCommand::Get { key: b("k3") })
            .await
            .unwrap_err(),
        ClientError::Protocol(Status::UnsupportedVersion)
    );

    let frames_before = client.metrics().v2_frames_sent;
    let codec_err = client
        .execute_command(DataCommand::Get {
            key: vec![b'a'; 32],
        })
        .await
        .unwrap_err();
    assert_eq!(
        codec_err,
        ClientError::Codec(CodecError::KeyTooLarge {
            actual: 32,
            max: 16,
        })
    );
    let m = client.metrics();
    assert_eq!(m.v2_frames_sent, frames_before);
    assert_eq!(m.retries_total, 0);
    assert_eq!(m.requests_failed, 4);
}

struct OverloadAndDupHandler {
    seen: RecordedTokens,
    responses: Mutex<VecDeque<HandlerResponseV2>>,
}

#[async_trait]
impl RequestHandlerV2 for OverloadAndDupHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        match request.payload {
            RequestPayloadV2::TopologyQuery { .. } => HandlerResponseV2::ok_topology(
                full_topology(*b"homekv-ovld-0015", 1, &[(1, "sim://ovld-1")]),
            ),
            RequestPayloadV2::Data(_) => {
                self.seen
                    .lock()
                    .unwrap()
                    .push((request.request_id, request.token));
                self.responses
                    .lock()
                    .unwrap()
                    .pop_front()
                    .unwrap_or_else(|| HandlerResponseV2::empty(Status::Overloaded))
            }
            RequestPayloadV2::ShardScan(_) => HandlerResponseV2::empty(Status::MalformedRequest),
        }
    }

    async fn handle_v1(&self, _request: Request) -> HandlerResponse {
        HandlerResponse::new(Status::MalformedRequest, Vec::new())
    }
}

#[tokio::test]
async fn test_15_overloaded_and_duplicate_inflight_retry_with_backoff_fresh_req_id_same_token() {
    let clock = Arc::new(SimClock::new(15_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 1515));
    let seen = Arc::new(Mutex::new(Vec::new()));
    transport.register_endpoint(
        "sim://ovld-1",
        Arc::new(OverloadAndDupHandler {
            seen: seen.clone(),
            responses: Mutex::new(VecDeque::from([
                HandlerResponseV2::empty(Status::Overloaded),
                HandlerResponseV2::empty(Status::DuplicateInflightRequestId),
                HandlerResponseV2::ok_data(DataResponse::Int(1)),
                // Exhaustion sequence for max_attempts == 3:
                HandlerResponseV2::empty(Status::Overloaded),
                HandlerResponseV2::empty(Status::Overloaded),
                HandlerResponseV2::empty(Status::Overloaded),
            ])),
        }),
    );

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://ovld-1".into()])
            .with_clock(clock.clone())
            .with_client_id(0xABCD_0015)
            .with_retry_policy(RetryPolicy {
                max_attempts: 3,
                base_backoff_ms: 10,
                max_backoff_ms: 100,
                per_attempt_timeout_ms: 2_000,
                request_timeout_ms: 5_000,
            }),
        transport,
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    let res = client
        .execute_command(DataCommand::Incr { key: b("ovld-k") })
        .await
        .unwrap();
    assert_eq!(res, DataResponse::Int(1));

    let calls = seen.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    assert!(calls[0].0 < calls[1].0 && calls[1].0 < calls[2].0);
    assert_eq!(
        calls[0].1,
        Some(IdempotencyToken {
            client_id: 0xABCD_0015,
            seq_no: 1,
        })
    );
    assert_eq!(calls[0].1, calls[1].1);
    assert_eq!(calls[1].1, calls[2].1);
    assert!(clock.now_ms() > 15_000);

    let m = client.metrics();
    assert_eq!(m.retries_overloaded, 1);
    assert_eq!(m.retries_duplicate_request_id, 1);
    assert_eq!(m.retries_total, 2);

    // Exhausting max_attempts == 3 returns RetriesExhausted.
    let err = client
        .execute_command(DataCommand::Incr {
            key: b("ovld-exhaust"),
        })
        .await
        .unwrap_err();
    assert_eq!(
        err,
        ClientError::RetriesExhausted {
            attempts: 3,
            last_error: Box::new(ClientError::Protocol(Status::Overloaded)),
        }
    );
    assert_eq!(client.metrics().retries_overloaded, 3);
}

struct Rf3V2TcpCluster {
    _root: TempDir,
    nodes: BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>,
    endpoints: BTreeMap<RaftNodeId, String>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Rf3V2TcpCluster {
    async fn start(tag: &str, shard_id: u16) -> Self {
        let root = TempDir::new(tag);
        let port_base = 26_000 + ((PORT_SEQ.fetch_add(1, Ordering::Relaxed) % 200) * 10) as u16;
        let cluster_name = format!("homekv-m9-client-rf3-{tag}-{port_base}");
        let bootstrap = ThreeNodeBootstrap::new(
            cluster_name.clone(),
            [
                BootstrapNode {
                    id: 1,
                    raft_endpoint: format!("127.0.0.1:{}", port_base + 1),
                },
                BootstrapNode {
                    id: 2,
                    raft_endpoint: format!("127.0.0.1:{}", port_base + 2),
                },
                BootstrapNode {
                    id: 3,
                    raft_endpoint: format!("127.0.0.1:{}", port_base + 3),
                },
            ],
        )
        .unwrap();
        let links = TestLinkController::default();

        let mut factories = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        let mut state_machines = BTreeMap::new();

        for id in 1..=3u64 {
            let cfg = Arc::new(
                Config {
                    cluster_name: cluster_name.clone(),
                    heartbeat_interval: 25,
                    election_timeout_min: 120,
                    election_timeout_max: 240,
                    snapshot_policy: SnapshotPolicy::Never,
                    max_in_snapshot_log_to_keep: 0,
                    purge_batch_size: 1,
                    ..Default::default()
                }
                .validate()
                .unwrap(),
            );
            let factory =
                HomeKvRaftNetworkFactory::new(id, bootstrap.clone(), 64, links.clone()).unwrap();
            let store = HomeKvRaftLogStore::open_with_config(
                root.0.join(format!("node-{id}.raft")),
                RaftWalConfig::default(),
            )
            .unwrap();
            let sm = HomeKvStateMachine::open_with_data_limits(
                root.0.join(format!("node-{id}.snapshot")),
                DEFAULT_SNAPSHOT_RECEIVE_LIMIT_BYTES,
                DataModelLimits::default(),
            )
            .unwrap();
            let raft = Raft::new(id, cfg, factory.clone(), store, sm.clone())
                .await
                .unwrap();
            factories.insert(id, factory);
            nodes.insert(id, raft);
            state_machines.insert(id, sm);
        }

        for factory in factories.values() {
            for (id, raft) in &nodes {
                factory
                    .register_handler(*id, Arc::new(raft.clone()))
                    .unwrap();
            }
        }

        let members = BTreeMap::from([
            (1, RaftNode::new(format!("127.0.0.1:{}", port_base + 1))),
            (2, RaftNode::new(format!("127.0.0.1:{}", port_base + 2))),
            (3, RaftNode::new(format!("127.0.0.1:{}", port_base + 3))),
        ]);
        match nodes[&1].initialize(members).await {
            Ok(_) | Err(openraft::error::RaftError::APIError(InitializeError::NotAllowed(_))) => {}
            Err(e) => panic!("initialize cluster failed: {e:?}"),
        }

        let mut listeners = BTreeMap::new();
        let mut endpoints = BTreeMap::new();
        for id in 1..=3u64 {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            endpoints.insert(id, listener.local_addr().unwrap().to_string());
            listeners.insert(id, listener);
        }

        let mut tasks = Vec::new();
        for id in 1..=3u64 {
            let handler = ReplicatedShardRequestHandler::new(
                nodes[&id].clone(),
                state_machines[&id].clone(),
                shard_id,
                32,
            )
            .with_redirect_metadata(1, endpoints.clone());
            let metrics = Arc::new(DataPlaneV2Metrics::default());
            let listener = listeners.remove(&id).unwrap();
            tasks.push(tokio::spawn(async move {
                let _ = serve_listener_v2_with_metrics(
                    listener,
                    Arc::new(handler),
                    CodecLimitsV2::default(),
                    RuntimeLimits::default(),
                    metrics,
                )
                .await;
            }));
        }

        Self {
            _root: root,
            nodes,
            endpoints,
            tasks,
        }
    }

    async fn leader(&self) -> RaftNodeId {
        wait_for(
            || async {
                let leaders: Vec<RaftNodeId> = self
                    .nodes
                    .iter()
                    .filter_map(|(id, raft)| {
                        let watch = raft.metrics();
                        let m = watch.borrow();
                        (m.state == ServerState::Leader && m.current_leader == Some(*id))
                            .then_some(*id)
                    })
                    .collect();
                if let [id] = leaders.as_slice() {
                    if self.nodes[id].ensure_linearizable().await.is_ok() {
                        return Some(*id);
                    }
                }
                None
            },
            Duration::from_secs(10),
            "rf3 leader",
        )
        .await
    }

    async fn stop(self) {
        for t in self.tasks {
            t.abort();
        }
        for raft in self.nodes.into_values() {
            let _ = raft.shutdown().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_16_real_tcp_e2e_placement_node_multi_shard_and_follower_redirect() {
    // Part A: Multi-group PlacementNode over real TCP (TcpClientTransport, TCP_NODELAY) across shards 0 and 7.
    let root = TempDir::new("place-tcp-e2e");
    let node = PlacementNode::start(PlacementNodeConfig {
        node_ids: vec![1, 2, 3, 4],
        catalog_voters: [1, 2, 3],
        data_dir: root.0.clone(),
        cluster_id: *b"homekv-m9-tcp-16",
        shards: vec![0, 7],
        drive_interval: Duration::from_secs(5),
        reconcile_interval: Duration::from_secs(5),
        election_min_ms: 150,
        election_max_ms: 300,
        ..PlacementNodeConfig::default()
    })
    .await
    .unwrap();

    for shard in [0u16, 7u16] {
        wait_for(
            || async {
                let id = node.group_leader(shard)?;
                let raft = node.group_raft(shard, id)?;
                raft.ensure_linearizable().await.ok().map(|_| id)
            },
            Duration::from_secs(15),
            "placement shard leader",
        )
        .await;
    }

    let mut listeners = BTreeMap::new();
    let mut endpoints = BTreeMap::new();
    for id in 1..=4u64 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        endpoints.insert(id, listener.local_addr().unwrap().to_string());
        listeners.insert(id, listener);
    }

    let mut servers = BTreeMap::new();
    for id in 1..=4u64 {
        let handle = node
            .serve_data_plane_v2_listener(
                id,
                listeners.remove(&id).unwrap(),
                endpoints.clone(),
                CodecLimitsV2::default(),
                RuntimeLimits::default(),
                16,
                Arc::new(homekv::data_model::SystemClock),
            )
            .unwrap();
        servers.insert(id, handle);
    }

    let committed = node.committed_state().await.unwrap();
    let standby = [1u64, 2, 3, 4]
        .into_iter()
        .find(|id| !committed.placements[&7].voters.contains(id))
        .unwrap();

    // Seed client with standby node 4 ONLY -> TopologyQuery discovers leaders for shards 0 and 7.
    let client = HomeKvClient::connect(ClientConfig::new(vec![endpoints[&standby].clone()]))
        .await
        .unwrap();

    let k0 = key_for_shard(0, "tcp-s0");
    let k7 = key_for_shard(7, "tcp-s7");
    let z7 = key_for_shard(7, "tcp-z7");

    assert_eq!(
        client
            .execute_command(DataCommand::Set {
                key: k0.clone(),
                value: b("val-0"),
                condition: SetCondition::Always,
                ttl: TtlSpec::Keep,
                return_prev: false,
            })
            .await
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );
    assert_eq!(
        client
            .execute_command(DataCommand::IncrBy {
                key: k7.clone(),
                delta: 10,
            })
            .await
            .unwrap(),
        DataResponse::Int(10)
    );
    assert_eq!(
        client
            .execute_command(DataCommand::ZAdd {
                key: z7.clone(),
                options: ZAddOptions::default(),
                items: vec![(TotalF64::new(4.5).unwrap(), b("alice"))],
            })
            .await
            .unwrap(),
        DataResponse::Uint(1)
    );
    assert_eq!(
        client
            .execute_command(DataCommand::Get { key: k0.clone() })
            .await
            .unwrap(),
        DataResponse::OptBytes(Some(b("val-0")))
    );
    assert_eq!(
        client
            .execute_command(DataCommand::GetInt { key: k7 })
            .await
            .unwrap(),
        DataResponse::OptInt(Some(10))
    );
    assert_eq!(
        client
            .execute_command(DataCommand::ZScore {
                key: z7,
                member: b("alice"),
            })
            .await
            .unwrap(),
        DataResponse::OptScore(Some(TotalF64::new(4.5).unwrap()))
    );
    assert_eq!(client.metrics().topology_refreshes, 1);

    for (_, srv) in servers {
        srv.shutdown().await;
    }

    // Also verify PlacementNode::start_data_plane_v2 directly via TcpClientTransport.
    let leader0 = node.group_leader(0).unwrap();
    let direct_srv = node
        .start_data_plane_v2(
            leader0,
            "127.0.0.1:0",
            BTreeMap::new(),
            CodecLimitsV2::default(),
            RuntimeLimits::default(),
            16,
            Arc::new(homekv::data_model::SystemClock),
        )
        .await
        .unwrap();
    let direct_ep = direct_srv.endpoint();
    let standby_srv = node
        .start_data_plane_v2(
            standby,
            "127.0.0.1:0",
            BTreeMap::from([
                (1, direct_ep.clone()),
                (2, direct_ep.clone()),
                (3, direct_ep.clone()),
                (4, direct_ep.clone()),
            ]),
            CodecLimitsV2::default(),
            RuntimeLimits::default(),
            16,
            Arc::new(homekv::data_model::SystemClock),
        )
        .await
        .unwrap();
    let direct_client = HomeKvClient::connect(ClientConfig::new(vec![standby_srv.endpoint()]))
        .await
        .unwrap();
    assert_eq!(
        direct_client
            .execute_command(DataCommand::Get { key: k0 })
            .await
            .unwrap(),
        DataResponse::OptBytes(Some(b("val-0")))
    );
    standby_srv.shutdown().await;
    direct_srv.shutdown().await;
    node.shutdown();

    // Part B: Guaranteed follower -> leader RouteRedirect over real TCP against RF=3 ReplicatedShardRequestHandler.
    let key_rf3 = key_for_shard(5, "tcp-rf3-redir");
    let rf3 = Rf3V2TcpCluster::start("redir", 5).await;
    let leader = rf3.leader().await;
    let follower = [1u64, 2, 3].into_iter().find(|id| *id != leader).unwrap();

    // Seed with follower endpoint ONLY -> TopologyQuery returns ClosedOrUnavailable -> fallback sends to follower ->
    // follower returns real RouteRedirect pointing to leader endpoint -> client redirects and succeeds!
    let rf3_client =
        HomeKvClient::connect(ClientConfig::new(vec![rf3.endpoints[&follower].clone()]))
            .await
            .unwrap();
    assert_eq!(
        rf3_client
            .execute_command(DataCommand::Incr {
                key: key_rf3.clone(),
            })
            .await
            .unwrap(),
        DataResponse::Int(1)
    );
    assert_eq!(
        rf3_client
            .execute_command(DataCommand::GetInt { key: key_rf3 })
            .await
            .unwrap(),
        DataResponse::OptInt(Some(1))
    );
    let m = rf3_client.metrics();
    assert!(m.redirects_received >= 1);
    assert!(m.retries_stale_route >= 1);
    assert_eq!(
        rf3_client.cached_route(5).unwrap().target_endpoint,
        rf3.endpoints[&leader]
    );
    rf3.stop().await;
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
    let snap = full_topology(*b"homekv-dst-00017", 1, &endpoints);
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
        transport.clone(),
    )
    .unwrap();

    let shards = [0u16, 7u16, 19u16, 42u16];
    let mut trace = Vec::with_capacity(60);

    for step in 0..60u32 {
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

#[tokio::test]
async fn test_17_same_seed_multi_fault_dst_replay_determinism() {
    let seed = 0x5EED_D570_0000_0017;
    let (trace_a, metrics_a, digests_a) = run_dst_workload(seed).await;
    let (trace_b, metrics_b, digests_b) = run_dst_workload(seed).await;

    assert_eq!(trace_a.len(), 60);
    assert_eq!(trace_a, trace_b);
    assert_eq!(metrics_a, metrics_b);
    assert_eq!(digests_a, digests_b);

    // Ensure faults actually occurred and were recovered deterministically.
    assert_eq!(metrics_a.requests_total, 60);
    assert_eq!(metrics_a.requests_succeeded, 60);
    assert_eq!(metrics_a.requests_failed, 0);
    assert!(metrics_a.retries_transport > 0);
    assert!(metrics_a.idempotency_tokens_minted > 0);
    assert_eq!(metrics_a.in_flight_requests, 0);
}

#[tokio::test]
async fn test_18_source_purity_audit_and_fixed_cardinality_metrics_under_churn() {
    // 1. Source purity audit on src/client.rs.
    let src_path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/client.rs");
    let src = fs::read_to_string(&src_path).expect("read src/client.rs");

    let tcp_marker = "impl ClientTransport for TcpClientTransport {";
    let tcp_start = src
        .find(tcp_marker)
        .expect("TcpClientTransport impl block must exist");
    let after_tcp = &src[tcp_start + tcp_marker.len()..];
    let mut brace_depth = 1usize;
    let mut tcp_end_rel = None;
    for (idx, ch) in after_tcp.char_indices() {
        match ch {
            '{' => brace_depth += 1,
            '}' => {
                brace_depth -= 1;
                if brace_depth == 0 {
                    tcp_end_rel = Some(idx);
                    break;
                }
            }
            _ => {}
        }
    }
    let tcp_end = tcp_start + tcp_marker.len() + tcp_end_rel.expect("matching brace") + 1;
    let tcp_block = &src[tcp_start..tcp_end];
    let non_tcp_src = format!("{}\n{}", &src[..tcp_start], &src[tcp_end..]);

    assert!(tcp_block.contains("tokio::net::TcpStream"));
    assert!(tcp_block.contains("tokio::time::sleep"));
    assert!(tcp_block.contains("set_nodelay(true)"));

    for forbidden in [
        "SystemTime::now",
        "Instant::now",
        "thread_rng",
        "tokio::time::",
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
        assert!(
            !non_tcp_src.contains(forbidden),
            "forbidden symbol `{forbidden}` found outside TcpClientTransport in src/client.rs"
        );
    }

    // 2. Fixed-cardinality SERIES_COUNT == 17 JSON key & value invariance under multi-shard/key/client churn.
    let clock = Arc::new(SimClock::new(18_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 1818));
    let store = ShardStore::spawn_with_clock(32, clock.clone());
    let snap = full_topology(*b"homekv-card-0018", 1, &[(1, "sim://card-1")]);
    transport.register_endpoint(
        "sim://card-1",
        Arc::new(
            ShardRequestHandler::local(store.clone())
                .with_clock(clock.clone())
                .with_topology(snap),
        ),
    );

    let mut expected_names: Option<Vec<&'static str>> = None;
    for client_idx in 1..=3u64 {
        let client = HomeKvClient::with_transport(
            ClientConfig::new(vec!["sim://card-1".into()])
                .with_clock(clock.clone())
                .with_client_id(10_000 + client_idx),
            transport.clone(),
        )
        .unwrap();

        for i in 0..20u32 {
            let key = format!("churn-{client_idx}-{i}").into_bytes();
            let _ = client
                .execute_command(DataCommand::Incr { key })
                .await
                .unwrap();

            let m = client.metrics();
            let series = m.series();
            assert_eq!(series.len(), HomeKvClientMetricsSnapshot::SERIES_COUNT);
            assert_eq!(HomeKvClientMetricsSnapshot::SERIES_COUNT, 17);

            let names: Vec<&'static str> = series.iter().map(|(k, _)| *k).collect();
            let name_set: BTreeSet<&str> = names.iter().copied().collect();
            assert_eq!(name_set.len(), 17);
            if let Some(prev) = &expected_names {
                assert_eq!(&names, prev);
            } else {
                expected_names = Some(names);
            }

            let json_val = serde_json::to_value(m).unwrap();
            let json_obj = json_val.as_object().unwrap();
            assert_eq!(json_obj.len(), 17);
            let json_keys: BTreeSet<&str> = json_obj.keys().map(String::as_str).collect();
            assert_eq!(json_keys, name_set);
            for (k, v) in series {
                assert_eq!(json_obj.get(k).and_then(|x| x.as_u64()), Some(v));
            }
        }
    }

    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn test_19_config_validation_and_deterministic_client_id_derivation() {
    assert!(matches!(
        ClientConfig::new(vec![]).validate(),
        Err(ClientError::InvalidConfig(_))
    ));
    assert!(matches!(
        ClientConfig::new(vec!["  ".into()]).validate(),
        Err(ClientError::InvalidConfig(_))
    ));
    assert!(matches!(
        ClientConfig::new(vec!["127.0.0.1:9000".into()])
            .with_max_in_flight_per_conn(0)
            .validate(),
        Err(ClientError::InvalidConfig(_))
    ));
    assert!(matches!(
        ClientConfig::new(vec!["127.0.0.1:9000".into()])
            .with_connect_timeout_ms(0)
            .validate(),
        Err(ClientError::InvalidConfig(_))
    ));
    assert!(matches!(
        RetryPolicy {
            max_attempts: 0,
            ..RetryPolicy::default()
        }
        .validate(),
        Err(ClientError::InvalidConfig(_))
    ));
    assert!(matches!(
        RetryPolicy {
            base_backoff_ms: 100,
            max_backoff_ms: 50,
            ..RetryPolicy::default()
        }
        .validate(),
        Err(ClientError::InvalidConfig(_))
    ));
    assert!(matches!(
        RetryPolicy {
            per_attempt_timeout_ms: 0,
            ..RetryPolicy::default()
        }
        .validate(),
        Err(ClientError::InvalidConfig(_))
    ));
    assert!(matches!(
        RetryPolicy {
            request_timeout_ms: 0,
            ..RetryPolicy::default()
        }
        .validate(),
        Err(ClientError::InvalidConfig(_))
    ));

    let transport = Arc::new(SimClientTransport::new(Arc::new(SimClock::new(1)), 1));
    let c1 = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://a".into()])
            .with_rng_seed(0x1234_5678)
            .with_client_id(0),
        transport.clone(),
    )
    .unwrap();
    let c2 = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://a".into()]).with_rng_seed(0x1234_5678),
        transport,
    )
    .unwrap();
    assert_ne!(c1.client_id(), 0);
    assert_ne!(c1.client_id(), c2.client_id());
    assert_eq!(c1.client_id(), c1.clone().client_id());

    let replay = Arc::new(SimClientTransport::new(Arc::new(SimClock::new(1)), 1));
    for expected in [c1.client_id(), c2.client_id()] {
        let client =
            HomeKvClient::with_transport(ClientConfig::new(vec!["sim://a".into()]), replay.clone())
                .unwrap();
        assert_eq!(client.client_id(), expected);
    }
}

#[tokio::test]
async fn test_20_sim_drop_request_and_timeout_keeps_stream_healthy_and_retries_cleanly() {
    let clock = Arc::new(SimClock::new(20_000));
    let transport = Arc::new(SimClientTransport::new(clock.clone(), 2020));
    let store = ShardStore::spawn_with_clock(16, clock.clone());
    let snap = full_topology(*b"homekv-drto-0020", 1, &[(1, "sim://drto-1")]);
    transport.register_endpoint(
        "sim://drto-1",
        Arc::new(
            ShardRequestHandler::local(store.clone())
                .with_clock(clock.clone())
                .with_topology(snap),
        ),
    );

    let client = HomeKvClient::with_transport(
        ClientConfig::new(vec!["sim://drto-1".into()])
            .with_clock(clock.clone())
            .with_retry_policy(RetryPolicy {
                max_attempts: 4,
                base_backoff_ms: 5,
                max_backoff_ms: 20,
                per_attempt_timeout_ms: 1_500,
                request_timeout_ms: 10_000,
            }),
        transport.clone(),
    )
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    // DropRequestAndTimeout drops the request BEFORE server ever sees it, keeps connection open, and advances SimClock.
    transport.queue_data_fault(
        "sim://drto-1",
        SimFault::DropRequestAndTimeout { advance_ms: 1_800 },
    );
    let res = client
        .execute_command(DataCommand::Incr { key: b("drto-key") })
        .await
        .unwrap();
    assert_eq!(res, DataResponse::Int(1));
    assert_eq!(transport.connect_count("sim://drto-1"), 1);
    assert_eq!(client.metrics().retries_transport, 1);
    assert_eq!(
        store
            .metrics_v2_on_shard(shard_for_key(b"drto-key").as_u16())
            .await
            .unwrap()
            .dedup_hits,
        0
    );

    // Unused imports sanity check: ensure decode helpers from data_plane compile & work with TcpClientTransport type.
    let _tcp = TcpClientTransport;
    let _ = (
        FRAME_PREFIX_LEN,
        VERSION_V2,
        FrameKind::Request,
        decode_prefix_versioned,
        decode_response_v2,
        encode_request_v2,
    );
    store.shutdown().await.unwrap();
}
