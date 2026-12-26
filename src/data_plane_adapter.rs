use crate::cluster::{RouteDecision, ShardRouteJudge};
use crate::data_model::{Clock, SystemClock};
use crate::data_plane::{
    Mutation as WireMutation, Request, RequestBody, RequestPayloadV2, RequestV2, Status,
    TopologySnapshot,
};
pub use crate::data_plane_runtime::TopologyProvider;
use crate::data_plane_runtime::{
    HandlerResponse, HandlerResponseV2, RequestHandler, RequestHandlerV2,
};
use crate::storage::{shard_for_key, Mutation, ShardEngineError, ShardStore};
use async_trait::async_trait;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteDisposition {
    Local,
    AdvisoryNotOwner,
}

pub trait RouteHintProvider: Send + Sync + 'static {
    fn disposition(&self, shard_id: u16) -> RouteDisposition;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct LocalRouteHints;

impl RouteHintProvider for LocalRouteHints {
    fn disposition(&self, _shard_id: u16) -> RouteDisposition {
        RouteDisposition::Local
    }
}

struct StaticTopologyProvider(TopologySnapshot);

#[async_trait]
impl TopologyProvider for StaticTopologyProvider {
    async fn topology_snapshot(&self, _min_epoch: Option<u64>) -> Option<TopologySnapshot> {
        Some(self.0.clone())
    }
}

#[derive(Clone)]
pub struct ShardRequestHandler<R = LocalRouteHints> {
    store: ShardStore,
    route_hints: Arc<R>,
    route_judge: Option<Arc<dyn ShardRouteJudge>>,
    clock: Arc<dyn Clock>,
    topology_provider: Option<Arc<dyn TopologyProvider>>,
}

impl ShardRequestHandler<LocalRouteHints> {
    pub fn local(store: ShardStore) -> Self {
        Self::new(store, Arc::new(LocalRouteHints))
    }
}

impl<R: RouteHintProvider> ShardRequestHandler<R> {
    pub fn new(store: ShardStore, route_hints: Arc<R>) -> Self {
        Self {
            store,
            route_hints,
            route_judge: None,
            clock: Arc::new(SystemClock),
            topology_provider: None,
        }
    }

    /// Attach a backend-neutral [`ShardRouteJudge`] (Raft committed catalog,
    /// Actor rendezvous judge, or test double). When present, every request is
    /// resolved before dispatch, superseding the advisory [`RouteHintProvider`].
    pub fn with_route_judge(mut self, judge: Arc<dyn ShardRouteJudge>) -> Self {
        self.route_judge = Some(judge);
        self
    }

    /// Attach a committed catalog resolver (M4-T3). When present, every
    /// request is resolved against the committed placement before dispatch;
    /// the resolver supersedes the advisory [`RouteHintProvider`].
    #[cfg(feature = "cluster-raft")]
    pub fn with_route_resolver(self, resolver: crate::routing::CommittedRouteResolver) -> Self {
        self.with_route_judge(Arc::new(resolver))
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn with_topology(self, snapshot: TopologySnapshot) -> Self {
        self.with_topology_provider(Arc::new(StaticTopologyProvider(snapshot)))
    }

    pub fn with_topology_provider(mut self, provider: Arc<dyn TopologyProvider>) -> Self {
        self.topology_provider = Some(provider);
        self
    }

    async fn execute(&self, request: Request) -> HandlerResponse {
        // Recompute shard identity from every raw key before consulting any
        // routing state (REQ-M4-ROUTE-001).
        if let Err(status) = validate_request_shard(&request) {
            return HandlerResponse::new(status, Vec::new());
        }

        if let Some(judge) = &self.route_judge {
            match judge.resolve_shard(request.shard_id).await {
                RouteDecision::Local { .. } => {}
                RouteDecision::Redirect(redirect) => {
                    return HandlerResponse::new(Status::StaleRouteOrNotOwner, redirect.encode());
                }
                RouteDecision::Unavailable => {
                    return HandlerResponse::new(Status::ClosedOrUnavailable, Vec::new());
                }
            }
        } else if self.route_hints.disposition(request.shard_id)
            == RouteDisposition::AdvisoryNotOwner
        {
            return HandlerResponse::new(Status::StaleRouteOrNotOwner, Vec::new());
        }

        let result = match request.body {
            RequestBody::Get { key } => {
                match self.store.try_get_on_shard(request.shard_id, &key).await {
                    Ok(Some(value)) => return HandlerResponse::ok(value),
                    Ok(None) => return HandlerResponse::new(Status::NotFound, Vec::new()),
                    Err(error) => Err(error),
                }
            }
            RequestBody::Set { key, value } => {
                self.store
                    .try_put_on_shard(request.shard_id, key, value)
                    .await
            }
            RequestBody::Delete { key } => {
                self.store.try_delete_on_shard(request.shard_id, key).await
            }
            RequestBody::Batch { mutations } => {
                let mutations = mutations
                    .into_iter()
                    .map(|mutation| match mutation {
                        WireMutation::Set { key, value } => Mutation::Put { key, value },
                        WireMutation::Delete { key } => Mutation::Delete { key },
                    })
                    .collect();
                self.store
                    .try_apply_batch_on_shard(request.shard_id, mutations)
                    .await
            }
        };

        match result {
            Ok(()) => HandlerResponse::ok(Vec::new()),
            Err(error) => HandlerResponse::new(status_for_engine_error(&error), Vec::new()),
        }
    }

    async fn execute_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        let op = match request.payload {
            RequestPayloadV2::TopologyQuery { min_epoch } => {
                if request.shard_id != 0 || request.token.is_some() {
                    return HandlerResponseV2::empty(Status::MalformedRequest);
                }
                return match &self.topology_provider {
                    Some(provider) => match provider.topology_snapshot(min_epoch).await {
                        Some(snapshot) => HandlerResponseV2::ok_topology(snapshot),
                        None => HandlerResponseV2::empty(Status::ClosedOrUnavailable),
                    },
                    None => HandlerResponseV2::empty(Status::ClosedOrUnavailable),
                };
            }
            RequestPayloadV2::ShardScan(query) => {
                let limits = crate::data_plane::CodecLimitsV2::default();
                if crate::data_plane::validate_shard_scan_query(request.token, &query, limits)
                    .is_err()
                {
                    return HandlerResponseV2::empty(Status::MalformedRequest);
                }
                if let Some(judge) = &self.route_judge {
                    match judge.resolve_shard(request.shard_id).await {
                        RouteDecision::Local { .. } => {}
                        RouteDecision::Redirect(redirect) => {
                            return HandlerResponseV2::redirect(redirect);
                        }
                        RouteDecision::Unavailable => {
                            return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
                        }
                    }
                } else if self.route_hints.disposition(request.shard_id)
                    == RouteDisposition::AdvisoryNotOwner
                {
                    return HandlerResponseV2::empty(Status::StaleRouteOrNotOwner);
                }
                let now_ms = self.clock.now_ms();
                return match self
                    .store
                    .try_scan_shard_at(request.shard_id, now_ms, query, limits)
                    .await
                {
                    Ok(Ok(page)) => HandlerResponseV2::ok_shard_scan(page),
                    Ok(Err(crate::data_plane::CodecError::ValueTooLarge { .. })) => {
                        HandlerResponseV2::empty(Status::InternalError)
                    }
                    Ok(Err(_)) => HandlerResponseV2::empty(Status::MalformedRequest),
                    Err(error) => HandlerResponseV2::empty(status_for_engine_error(&error)),
                };
            }
            RequestPayloadV2::Data(op) => op,
        };

        // Recompute shard identity from the key before consulting any routing
        // state (REQ-M4-ROUTE-001, REQ-P2-INGRESS-001).
        if shard_for_key(op.key()).as_u16() != request.shard_id {
            return HandlerResponseV2::empty(Status::WrongShard);
        }

        if let Some(judge) = &self.route_judge {
            match judge.resolve_shard(request.shard_id).await {
                RouteDecision::Local { .. } => {}
                RouteDecision::Redirect(redirect) => {
                    return HandlerResponseV2::redirect(redirect);
                }
                RouteDecision::Unavailable => {
                    return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
                }
            }
        } else if self.route_hints.disposition(request.shard_id)
            == RouteDisposition::AdvisoryNotOwner
        {
            return HandlerResponseV2::empty(Status::StaleRouteOrNotOwner);
        }

        let now_ms = self.clock.now_ms();
        match self.store.try_execute_at(now_ms, request.token, op).await {
            Ok(Ok(response)) => HandlerResponseV2::ok_data(response),
            Ok(Err(error)) => HandlerResponseV2::domain_error(error),
            Err(error) => HandlerResponseV2::empty(status_for_engine_error(&error)),
        }
    }

    fn try_execute_v2_fast(&self, request: RequestV2) -> Result<HandlerResponseV2, RequestV2> {
        if self.route_judge.is_some()
            || matches!(
                request.payload,
                RequestPayloadV2::TopologyQuery { .. } | RequestPayloadV2::ShardScan(_)
            )
        {
            return Err(request);
        }
        let RequestPayloadV2::Data(op) = request.payload else {
            return Err(request);
        };

        // Recompute shard identity from the key before consulting any routing
        // state (REQ-M4-ROUTE-001, REQ-P2-INGRESS-001).
        if shard_for_key(op.key()).as_u16() != request.shard_id {
            return Ok(HandlerResponseV2::empty(Status::WrongShard));
        }

        if self.route_hints.disposition(request.shard_id) == RouteDisposition::AdvisoryNotOwner {
            return Ok(HandlerResponseV2::empty(Status::StaleRouteOrNotOwner));
        }

        let now_ms = self.clock.now_ms();
        let response = match self
            .store
            .try_execute_fast_at_on_shard(request.shard_id, now_ms, request.token, op)
        {
            Ok(Ok(response)) => HandlerResponseV2::ok_data(response),
            Ok(Err(error)) => HandlerResponseV2::domain_error(error),
            Err(error) => HandlerResponseV2::empty(status_for_engine_error(&error)),
        };
        Ok(response)
    }

    fn try_execute_v2_get_into(
        &self,
        shard_id: u16,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<Result<bool, Status>> {
        if self.route_judge.is_some() {
            return None;
        }
        if shard_for_key(key).as_u16() != shard_id {
            return Some(Err(Status::WrongShard));
        }
        if self.route_hints.disposition(shard_id) == RouteDisposition::AdvisoryNotOwner {
            return Some(Err(Status::StaleRouteOrNotOwner));
        }
        match self.store.get_fast_v2_bytes_into_on_shard(shard_id, key, out)? {
            Ok(found) => Some(Ok(found)),
            Err(error) => Some(Err(status_for_engine_error(&error))),
        }
    }
}

#[async_trait]
impl<R: RouteHintProvider> RequestHandler for ShardRequestHandler<R> {
    async fn handle(&self, request: Request) -> HandlerResponse {
        self.execute(request).await
    }
}

#[async_trait]
impl<R: RouteHintProvider> RequestHandlerV2 for ShardRequestHandler<R> {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        self.execute_v2(request).await
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.handle(request).await
    }

    fn try_handle_v2_fast(&self, request: RequestV2) -> Result<HandlerResponseV2, RequestV2> {
        self.try_execute_v2_fast(request)
    }

    fn try_handle_v2_get_into(
        &self,
        shard_id: u16,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<Result<bool, Status>> {
        self.try_execute_v2_get_into(shard_id, key, out)
    }
}

/// Recompute the shard identity from every raw key in the request and check
/// it against the claimed `shard_id` (REQ-M4-ROUTE-001, REQ-M4-MAP-001).
/// Runs before any routing state is consulted.
fn validate_request_shard(request: &Request) -> Result<(), Status> {
    let keys: Vec<&[u8]> = match &request.body {
        RequestBody::Get { key } | RequestBody::Set { key, .. } | RequestBody::Delete { key } => {
            vec![key.as_slice()]
        }
        RequestBody::Batch { mutations } => mutations
            .iter()
            .map(|mutation| match mutation {
                WireMutation::Set { key, .. } => key.as_slice(),
                WireMutation::Delete { key } => key.as_slice(),
            })
            .collect(),
    };
    for key in keys {
        if shard_for_key(key).as_u16() != request.shard_id {
            return Err(Status::WrongShard);
        }
    }
    Ok(())
}

pub fn status_for_engine_error(error: &ShardEngineError) -> Status {
    match error {
        ShardEngineError::InvalidShard(_)
        | ShardEngineError::WrongShard { .. }
        | ShardEngineError::CrossShardBatch { .. } => Status::WrongShard,
        ShardEngineError::QueueFull => Status::Overloaded,
        ShardEngineError::Closed => Status::ClosedOrUnavailable,
        ShardEngineError::EmptyBatch => Status::MalformedRequest,
        ShardEngineError::OwnerStopped => Status::InternalError,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_plane::{Mutation as WireMutation, RequestBody};
    use crate::storage::{shard_for_key, ShardId, LOGICAL_SHARD_COUNT};

    fn request(id: u64, shard_id: u16, body: RequestBody) -> Request {
        Request {
            request_id: id,
            shard_id,
            body,
        }
    }

    fn same_shard_keys() -> (Vec<u8>, Vec<u8>) {
        let first = b"compact-batch-a".to_vec();
        let target = shard_for_key(&first);
        for i in 0..100_000u32 {
            let candidate = format!("compact-batch-{i}").into_bytes();
            if candidate != first && shard_for_key(&candidate) == target {
                return (first, candidate);
            }
        }
        panic!("failed to find same-shard key");
    }

    #[tokio::test]
    async fn get_set_delete_follow_m1_semantics() {
        let store = ShardStore::spawn(8);
        let handler = ShardRequestHandler::local(store.clone());
        let key = b"compact-key".to_vec();
        let shard = shard_for_key(&key).as_u16();

        let missing = handler
            .handle(request(1, shard, RequestBody::Get { key: key.clone() }))
            .await;
        assert_eq!(missing.status, Status::NotFound);

        let set = handler
            .handle(request(
                2,
                shard,
                RequestBody::Set {
                    key: key.clone(),
                    value: b"value".to_vec(),
                },
            ))
            .await;
        assert_eq!(set.status, Status::Ok);

        let get = handler
            .handle(request(3, shard, RequestBody::Get { key: key.clone() }))
            .await;
        assert_eq!(get.status, Status::Ok);
        assert_eq!(get.body, b"value");

        let delete = handler
            .handle(request(4, shard, RequestBody::Delete { key: key.clone() }))
            .await;
        assert_eq!(delete.status, Status::Ok);
        assert_eq!(store.get(&key).await.unwrap(), None);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn wrong_claimed_shard_is_rejected_before_mutation() {
        let store = ShardStore::spawn(8);
        let handler = ShardRequestHandler::local(store.clone());
        let key = b"wrong-route".to_vec();
        let actual = shard_for_key(&key).as_u16();
        let wrong = (actual + 1) % LOGICAL_SHARD_COUNT;

        let response = handler
            .handle(request(
                1,
                wrong,
                RequestBody::Set {
                    key: key.clone(),
                    value: b"nope".to_vec(),
                },
            ))
            .await;
        assert_eq!(response.status, Status::WrongShard);
        assert_eq!(store.get(&key).await.unwrap(), None);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cross_shard_batch_is_rejected_before_application() {
        let store = ShardStore::spawn(8);
        let handler = ShardRequestHandler::local(store.clone());
        let key_a = b"batch-a".to_vec();
        let shard = shard_for_key(&key_a).as_u16();
        let key_b = (0..100_000u32)
            .map(|i| format!("other-{i}").into_bytes())
            .find(|key| shard_for_key(key).as_u16() != shard)
            .unwrap();

        let response = handler
            .handle(request(
                1,
                shard,
                RequestBody::Batch {
                    mutations: vec![
                        WireMutation::Set {
                            key: key_a.clone(),
                            value: b"a".to_vec(),
                        },
                        WireMutation::Set {
                            key: key_b.clone(),
                            value: b"b".to_vec(),
                        },
                    ],
                },
            ))
            .await;
        assert_eq!(response.status, Status::WrongShard);
        assert_eq!(store.get(&key_a).await.unwrap(), None);
        assert_eq!(store.get(&key_b).await.unwrap(), None);
        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn same_shard_batch_applies_atomically_via_m1_primitive() {
        let store = ShardStore::spawn(8);
        let handler = ShardRequestHandler::local(store.clone());
        let (key_a, key_b) = same_shard_keys();
        let shard = shard_for_key(&key_a).as_u16();

        let response = handler
            .handle(request(
                1,
                shard,
                RequestBody::Batch {
                    mutations: vec![
                        WireMutation::Set {
                            key: key_a.clone(),
                            value: b"a".to_vec(),
                        },
                        WireMutation::Set {
                            key: key_b.clone(),
                            value: b"b".to_vec(),
                        },
                    ],
                },
            ))
            .await;
        assert_eq!(response.status, Status::Ok);
        assert_eq!(store.get(&key_a).await.unwrap(), Some(b"a".to_vec()));
        assert_eq!(store.get(&key_b).await.unwrap(), Some(b"b".to_vec()));
        store.shutdown().await.unwrap();
    }

    #[derive(Default)]
    struct NotOwner;

    impl RouteHintProvider for NotOwner {
        fn disposition(&self, _shard_id: u16) -> RouteDisposition {
            RouteDisposition::AdvisoryNotOwner
        }
    }

    #[tokio::test]
    async fn advisory_not_owner_maps_without_claiming_consensus_authority() {
        let store = ShardStore::spawn(8);
        let handler = ShardRequestHandler::new(store.clone(), Arc::new(NotOwner));
        let key = b"hint-only".to_vec();
        let shard = shard_for_key(&key).as_u16();
        let response = handler
            .handle(request(1, shard, RequestBody::Get { key }))
            .await;
        assert_eq!(response.status, Status::StaleRouteOrNotOwner);
        store.shutdown().await.unwrap();
    }

    #[test]
    fn engine_errors_have_stable_status_translation() {
        let shard0 = ShardId::new(0).unwrap();
        let shard1 = ShardId::new(1).unwrap();
        assert_eq!(
            status_for_engine_error(&ShardEngineError::QueueFull),
            Status::Overloaded
        );
        assert_eq!(
            status_for_engine_error(&ShardEngineError::Closed),
            Status::ClosedOrUnavailable
        );
        assert_eq!(
            status_for_engine_error(&ShardEngineError::OwnerStopped),
            Status::InternalError
        );
        assert_eq!(
            status_for_engine_error(&ShardEngineError::WrongShard {
                expected: shard0,
                actual: shard1,
            }),
            Status::WrongShard
        );
        assert_eq!(
            status_for_engine_error(&ShardEngineError::EmptyBatch),
            Status::MalformedRequest
        );
    }

    struct StaticJudge(RouteDecision);

    #[async_trait]
    impl ShardRouteJudge for StaticJudge {
        async fn resolve_shard(&self, _shard_id: u16) -> RouteDecision {
            self.0.clone()
        }
    }

    #[tokio::test]
    async fn custom_route_judge_works_without_cluster_raft() {
        use crate::cluster::{RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};

        let store = ShardStore::spawn(8);
        let redirect = RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: 7,
            leader_hint: Some(2),
            endpoint_hint: Some("127.0.0.1:20099".to_string()),
        };
        let handler = ShardRequestHandler::local(store.clone()).with_route_judge(Arc::new(
            StaticJudge(RouteDecision::Redirect(redirect.clone())),
        ));

        let key = b"judge-key".to_vec();
        let actual = shard_for_key(&key).as_u16();
        let wrong = (actual + 1) % LOGICAL_SHARD_COUNT;

        // WrongShard must still happen before consulting the judge.
        let wrong_resp = handler
            .handle(request(1, wrong, RequestBody::Get { key: key.clone() }))
            .await;
        assert_eq!(wrong_resp.status, Status::WrongShard);

        // Matching shard delegates to the judge and encodes RouteRedirect.
        let redirected = handler
            .handle(request(2, actual, RequestBody::Get { key }))
            .await;
        assert_eq!(redirected.status, Status::StaleRouteOrNotOwner);
        assert_eq!(RouteRedirect::decode(&redirected.body), Some(redirect));

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn v2_fast_path_matches_local_semantics_and_falls_back_cleanly() {
        use crate::data_model::{DataCommand, DataResponse, SetCondition, TtlSpec};
        use crate::data_plane::{RequestPayloadV2, RequestV2};

        let store = ShardStore::spawn(8);
        let handler = ShardRequestHandler::local(store.clone());
        let key = b"adapter-fast-key".to_vec();
        let shard = shard_for_key(&key).as_u16();
        let wrong = (shard + 1) % LOGICAL_SHARD_COUNT;

        let wrong_resp = handler
            .try_handle_v2_fast(RequestV2 {
                request_id: 1,
                shard_id: wrong,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get { key: key.clone() }),
            })
            .unwrap();
        assert_eq!(wrong_resp.status, Status::WrongShard);

        let set_resp = handler
            .try_handle_v2_fast(RequestV2 {
                request_id: 2,
                shard_id: shard,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Set {
                    key: key.clone(),
                    value: b"val".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                }),
            })
            .unwrap();
        assert_eq!(set_resp.status, Status::Ok);

        let get_resp = handler
            .try_handle_v2_fast(RequestV2 {
                request_id: 3,
                shard_id: shard,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get { key: key.clone() }),
            })
            .unwrap();
        assert_eq!(
            get_resp,
            HandlerResponseV2::ok_data(DataResponse::OptBytes(Some(b"val".to_vec())))
        );

        let topo_fallback = handler.try_handle_v2_fast(RequestV2 {
            request_id: 4,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
        });
        assert!(topo_fallback.is_err());

        let judged = ShardRequestHandler::local(store.clone())
            .with_route_judge(Arc::new(StaticJudge(RouteDecision::Unavailable)));
        let judged_fallback = judged.try_handle_v2_fast(RequestV2 {
            request_id: 5,
            shard_id: shard,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key: key.clone() }),
        });
        assert!(judged_fallback.is_err());

        let not_owner = ShardRequestHandler::new(store.clone(), Arc::new(NotOwner));
        let redirect_resp = not_owner
            .try_handle_v2_fast(RequestV2 {
                request_id: 6,
                shard_id: shard,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get { key }),
            })
            .unwrap();
        assert_eq!(redirect_resp.status, Status::StaleRouteOrNotOwner);

        store.shutdown().await.unwrap();
    }

    // ---- M4-T3 committed routing tests ----
    #[cfg(feature = "cluster-raft")]
    mod raft_routing_tests {
        use super::*;
        use crate::placement::{CatalogCommand, CatalogResponse, EligibleNode, PlacementCatalog};
        use crate::raft::RaftNodeId;
        use crate::routing::{CommittedRouteResolver, RouteRedirect};
        use tokio::sync::RwLock;

        const ROUTE_CLUSTER_ID: [u8; 16] = *b"homekv-m4-t3rtes";

        fn route_node(node_id: RaftNodeId, endpoint: &str) -> EligibleNode {
            EligibleNode {
                node_id,
                raft_endpoint: endpoint.to_string(),
                failure_domain: "test".to_string(),
            }
        }

        fn route_catalog(nodes: Vec<EligibleNode>) -> PlacementCatalog {
            let mut catalog = PlacementCatalog::default();
            assert_eq!(
                catalog
                    .apply(CatalogCommand::Bootstrap {
                        cluster_id: ROUTE_CLUSTER_ID,
                        eligible_nodes: nodes,
                    })
                    .unwrap(),
                CatalogResponse::Initialized { placement_epoch: 1 }
            );
            catalog
        }

        fn three_node_catalog() -> PlacementCatalog {
            route_catalog(vec![
                route_node(1, "n1"),
                route_node(2, "n2"),
                route_node(3, "n3"),
            ])
        }

        fn routed_handler(
            node_id: RaftNodeId,
            catalog: PlacementCatalog,
        ) -> (ShardRequestHandler, ShardStore) {
            let store = ShardStore::spawn(8);
            let resolver = CommittedRouteResolver::new(node_id, Arc::new(RwLock::new(catalog)));
            let handler = ShardRequestHandler::local(store.clone()).with_route_resolver(resolver);
            (handler, store)
        }

        #[tokio::test]
        async fn wrong_shard_is_rejected_before_routing() {
            // Even a committed voter never consults routing state for bad input.
            let (handler, store) = routed_handler(1, three_node_catalog());
            let key = b"route-wrong-shard".to_vec();
            let actual = shard_for_key(&key).as_u16();
            let wrong = (actual + 1) % LOGICAL_SHARD_COUNT;

            let response = handler
                .handle(request(
                    1,
                    wrong,
                    RequestBody::Set {
                        key: key.clone(),
                        value: b"nope".to_vec(),
                    },
                ))
                .await;
            assert_eq!(response.status, Status::WrongShard);
            assert_eq!(store.get(&key).await.unwrap(), None);
            store.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn cross_shard_batch_is_rejected_before_routing() {
            let (handler, store) = routed_handler(1, three_node_catalog());
            let key_a = b"route-batch-a".to_vec();
            let shard = shard_for_key(&key_a).as_u16();
            let key_b = (0..100_000u32)
                .map(|i| format!("route-other-{i}").into_bytes())
                .find(|key| shard_for_key(key).as_u16() != shard)
                .unwrap();

            let response = handler
                .handle(request(
                    1,
                    shard,
                    RequestBody::Batch {
                        mutations: vec![
                            WireMutation::Set {
                                key: key_a.clone(),
                                value: b"a".to_vec(),
                            },
                            WireMutation::Set {
                                key: key_b.clone(),
                                value: b"b".to_vec(),
                            },
                        ],
                    },
                ))
                .await;
            assert_eq!(response.status, Status::WrongShard);
            assert_eq!(store.get(&key_a).await.unwrap(), None);
            assert_eq!(store.get(&key_b).await.unwrap(), None);
            store.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn non_member_receives_redirect_and_applies_nothing() {
            let (handler, store) = routed_handler(99, three_node_catalog());
            let key = b"route-redirect".to_vec();
            let shard = shard_for_key(&key).as_u16();

            for (id, body) in [
                (
                    1,
                    RequestBody::Set {
                        key: key.clone(),
                        value: b"nope".to_vec(),
                    },
                ),
                (2, RequestBody::Get { key: key.clone() }),
                (3, RequestBody::Delete { key: key.clone() }),
            ] {
                let response = handler.handle(request(id, shard, body)).await;
                assert_eq!(response.status, Status::StaleRouteOrNotOwner);
                let redirect = RouteRedirect::decode(&response.body)
                    .expect("redirect body must carry a decodable route hint");
                assert_eq!(redirect.route_epoch, 1);
                assert!(redirect.leader_hint.is_some());
                assert!(redirect.endpoint_hint.is_some());
            }
            // Nothing was applied or acknowledged locally.
            assert_eq!(store.get(&key).await.unwrap(), None);
            store.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn member_serves_locally_through_resolver() {
            let (handler, store) = routed_handler(1, three_node_catalog());
            let key = b"route-local".to_vec();
            let shard = shard_for_key(&key).as_u16();

            let set = handler
                .handle(request(
                    1,
                    shard,
                    RequestBody::Set {
                        key: key.clone(),
                        value: b"v".to_vec(),
                    },
                ))
                .await;
            assert_eq!(set.status, Status::Ok);

            let get = handler
                .handle(request(2, shard, RequestBody::Get { key: key.clone() }))
                .await;
            assert_eq!(get.status, Status::Ok);
            assert_eq!(get.body, b"v");
            store.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn uninitialized_catalog_is_unavailable() {
            let (handler, store) = routed_handler(1, PlacementCatalog::default());
            let key = b"route-unready".to_vec();
            let shard = shard_for_key(&key).as_u16();

            let response = handler
                .handle(request(1, shard, RequestBody::Get { key }))
                .await;
            assert_eq!(response.status, Status::ClosedOrUnavailable);
            store.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn redirect_then_retry_on_member_preserves_idempotent_write() {
            let catalog = three_node_catalog();
            let (outsider, _) = routed_handler(99, catalog.clone());
            let (member, store) = routed_handler(1, catalog);
            let key = b"route-retry".to_vec();
            let shard = shard_for_key(&key).as_u16();
            let set = || RequestBody::Set {
                key: key.clone(),
                value: b"v".to_vec(),
            };

            // Stale route: the non-member redirects without applying.
            let redirected = outsider.handle(request(1, shard, set())).await;
            assert_eq!(redirected.status, Status::StaleRouteOrNotOwner);
            assert!(RouteRedirect::decode(&redirected.body).is_some());

            // Retry against the committed owner: the write lands exactly once
            // per attempt and repeats are idempotent.
            for id in 2..=3 {
                let retried = member.handle(request(id, shard, set())).await;
                assert_eq!(retried.status, Status::Ok);
            }
            let get = member
                .handle(request(4, shard, RequestBody::Get { key: key.clone() }))
                .await;
            assert_eq!(get.status, Status::Ok);
            assert_eq!(get.body, b"v");
            store.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn concurrent_multi_shard_history_during_route_refresh() {
            // Verification §6: concurrent GET/SET across shards while the
            // committed view flips. Every response is either served by a
            // committed voter or a clean redirect; acknowledged writes are
            // exactly the applied writes, in real-time order per key.
            //
            // One of the eight clients also refreshes ownership between
            // requests. Its own requests must exercise both routes even when
            // all other clients run to completion in one scheduler turn.
            let catalog_b = route_catalog(vec![
                route_node(1, "n1"),
                route_node(2, "n2"),
                route_node(4, "n4"),
            ]);
            let shared = Arc::new(RwLock::new(three_node_catalog()));
            let store = ShardStore::spawn(16);
            let handler = ShardRequestHandler::local(store.clone())
                .with_route_resolver(CommittedRouteResolver::new(3, shared.clone()));
            let catalog_b = Arc::new(catalog_b);
            let catalog_a = Arc::new(three_node_catalog());
            let workers: Vec<_> = (0..8u32)
                .map(|task| {
                    let handler = handler.clone();
                    let shared = shared.clone();
                    let catalog_a = catalog_a.clone();
                    let catalog_b = catalog_b.clone();
                    tokio::spawn(async move {
                        let mut applied = Vec::new();
                        let mut rejected = Vec::new();
                        for i in 0..25u32 {
                            let key = format!("hist-{task}-{i}").into_bytes();
                            let value = format!("v-{task}-{i}").into_bytes();
                            let shard = shard_for_key(&key).as_u16();
                            if task == 0 && i > 0 {
                                let next = if i % 2 == 1 { &catalog_b } else { &catalog_a };
                                *shared.write().await = next.as_ref().clone();
                            }
                            let set = handler
                                .handle(request(
                                    (task as u64) * 1000 + i as u64,
                                    shard,
                                    RequestBody::Set {
                                        key: key.clone(),
                                        value: value.clone(),
                                    },
                                ))
                                .await;
                            match set.status {
                                Status::Ok => {
                                    // Read-your-write on the same handler/store.
                                    let get = handler
                                        .handle(request(
                                            (task as u64) * 1000 + 500 + i as u64,
                                            shard,
                                            RequestBody::Get { key: key.clone() },
                                        ))
                                        .await;
                                    assert!(
                                        get.status == Status::Ok && get.body == value
                                            || get.status == Status::StaleRouteOrNotOwner,
                                        "unexpected GET after acknowledged SET: {:?}",
                                        get.status
                                    );
                                    applied.push((key, value));
                                }
                                Status::StaleRouteOrNotOwner => {
                                    assert!(RouteRedirect::decode(&set.body).is_some());
                                    rejected.push(key);
                                }
                                other => panic!("unexpected SET status: {other:?}"),
                            }
                        }
                        (applied, rejected)
                    })
                })
                .collect();

            let mut applied_all = Vec::new();
            let mut rejected_all = Vec::new();
            for worker in workers {
                let (applied, rejected) = worker.await.unwrap();
                applied_all.extend(applied);
                rejected_all.extend(rejected);
            }

            // Settle on view A (node 3 is a member) and check the final state:
            // every acknowledged write is present exactly, every rejected write
            // was never applied.
            *shared.write().await = three_node_catalog();
            for (key, value) in &applied_all {
                assert_eq!(
                    store.get(key).await.unwrap().as_deref(),
                    Some(value.as_slice()),
                    "acknowledged write missing for key {key:?}"
                );
            }
            for key in &rejected_all {
                assert_eq!(
                    store.get(key).await.unwrap(),
                    None,
                    "rejected write was applied for key {key:?}"
                );
            }
            assert!(!applied_all.is_empty(), "expected some writes to land");
            assert!(
                !rejected_all.is_empty(),
                "expected some redirects during flaps"
            );
            store.shutdown().await.unwrap();
        }

        #[tokio::test]
        async fn v2_local_handler_enforces_pre_routing_shard_clock_dedup_domain_error_and_topology()
        {
            use crate::data_model::{
                DataCommand, DataError, DataResponse, IdempotencyToken, MutationResult,
                SetCondition, SimClock, TtlSpec,
            };
            use crate::data_plane::{
                RequestPayloadV2, RequestV2, ResponsePayloadV2, TopologyNodeInfo, TopologyShardInfo,
            };

            let clock = Arc::new(SimClock::new(1_000));
            let store = ShardStore::spawn_with_clock(8, clock.clone());
            let snap = TopologySnapshot {
                cluster_id: ROUTE_CLUSTER_ID,
                placement_epoch: 1,
                nodes: vec![TopologyNodeInfo {
                    node_id: 1,
                    data_endpoint: "127.0.0.1:9001".into(),
                    failure_domain: "fd-1".into(),
                }],
                shards: vec![TopologyShardInfo {
                    shard_id: 0,
                    voters: [1, 2, 3],
                    desired_leader: 1,
                    leader_hint: Some(1),
                    epoch: 1,
                }],
            };

            let unconfigured = ShardRequestHandler::local(store.clone()).with_clock(clock.clone());
            let topo_unavail = unconfigured
                .handle_v2(RequestV2 {
                    request_id: 1,
                    shard_id: 0,
                    token: None,
                    payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
                })
                .await;
            assert_eq!(topo_unavail.status, Status::ClosedOrUnavailable);

            let resolver =
                CommittedRouteResolver::new(1, Arc::new(RwLock::new(three_node_catalog())));
            let handler = ShardRequestHandler::local(store.clone())
                .with_clock(clock.clone())
                .with_route_resolver(resolver)
                .with_topology(snap.clone());

            let bad_topo = handler
                .handle_v2(RequestV2 {
                    request_id: 2,
                    shard_id: 1,
                    token: None,
                    payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
                })
                .await;
            assert_eq!(bad_topo.status, Status::MalformedRequest);

            let good_topo = handler
                .handle_v2(RequestV2 {
                    request_id: 3,
                    shard_id: 0,
                    token: None,
                    payload: RequestPayloadV2::TopologyQuery { min_epoch: Some(1) },
                })
                .await;
            assert_eq!(good_topo.status, Status::Ok);
            assert_eq!(good_topo.payload, ResponsePayloadV2::Topology(snap));

            let key = b"v2-adapter-ttl".to_vec();
            let shard = shard_for_key(&key).as_u16();
            let wrong_shard = (shard + 1) % LOGICAL_SHARD_COUNT;

            // Pre-routing WrongShard even before consulting resolver (tested with outsider too).
            let outsider = ShardRequestHandler::local(store.clone()).with_route_resolver(
                CommittedRouteResolver::new(99, Arc::new(RwLock::new(three_node_catalog()))),
            );
            let wrong = outsider
                .handle_v2(RequestV2 {
                    request_id: 4,
                    shard_id: wrong_shard,
                    token: None,
                    payload: RequestPayloadV2::Data(DataCommand::Get { key: key.clone() }),
                })
                .await;
            assert_eq!(wrong.status, Status::WrongShard);

            let redirected = outsider
                .handle_v2(RequestV2 {
                    request_id: 5,
                    shard_id: shard,
                    token: None,
                    payload: RequestPayloadV2::Data(DataCommand::Get { key: key.clone() }),
                })
                .await;
            assert_eq!(redirected.status, Status::StaleRouteOrNotOwner);
            assert!(matches!(redirected.payload, ResponsePayloadV2::Redirect(_)));

            let set_resp = handler
                .handle_v2(RequestV2 {
                    request_id: 6,
                    shard_id: shard,
                    token: None,
                    payload: RequestPayloadV2::Data(DataCommand::Set {
                        key: key.clone(),
                        value: b"hello".to_vec(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::RelativeMs(500),
                        return_prev: false,
                    }),
                })
                .await;
            assert_eq!(
                set_resp,
                HandlerResponseV2::ok_data(DataResponse::Mutation(MutationResult {
                    applied: true,
                    version: 1,
                    prev_value: None,
                }))
            );

            let incr_err = handler
                .handle_v2(RequestV2 {
                    request_id: 7,
                    shard_id: shard,
                    token: Some(IdempotencyToken {
                        client_id: 10,
                        seq_no: 1,
                    }),
                    payload: RequestPayloadV2::Data(DataCommand::Incr { key: key.clone() }),
                })
                .await;
            assert_eq!(
                incr_err,
                HandlerResponseV2::domain_error(DataError::WrongType)
            );

            // Advance SimClock past TTL -> expired cleanly.
            clock.set_ms(1_600);
            let expired = handler
                .handle_v2(RequestV2 {
                    request_id: 8,
                    shard_id: shard,
                    token: None,
                    payload: RequestPayloadV2::Data(DataCommand::Get { key }),
                })
                .await;
            assert_eq!(
                expired,
                HandlerResponseV2::ok_data(DataResponse::OptBytes(None))
            );
            store.shutdown().await.unwrap();
        }
    }
}
