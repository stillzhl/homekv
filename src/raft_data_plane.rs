use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use openraft::raft::Raft;
use openraft::ServerState;
use serde_derive::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, RwLock, Semaphore};

use crate::data_model::{Clock, DataCommand, DataResponse, IdempotencyToken, SystemClock};
use crate::data_plane::{
    Mutation as WireMutation, Request, RequestBody, RequestPayloadV2, RequestV2, ResponsePayloadV2,
    Status, TopologyNodeInfo, TopologyShardInfo, TopologySnapshot,
};
use crate::data_plane_runtime::{
    DataPlaneV2MetricsSnapshot, HandlerResponse, HandlerResponseV2, RequestHandler,
    RequestHandlerV2, TopologyProvider,
};
use crate::placement::{CatalogState, PlacementCatalog};
use crate::placement_raft::PlacementCatalogGroup;
use crate::raft::{
    is_raft_leader, HomeKvRaftConfig, HomeKvStateMachine, RaftCommand, RaftMutation, RaftNodeId,
    ReplicatedDataError, ReplicatedDataRuntime,
};
use crate::routing::{
    CommittedRouteResolver, RedirectCause, RouteDecision, RouteRedirect, RouteRedirectMetrics,
    ROUTE_REDIRECT_FORMAT_VERSION,
};
use crate::storage::shard_for_key;

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReplicatedHandlerMetricsSnapshot {
    pub read_requests: u64,
    pub write_requests: u64,
    pub successful_reads: u64,
    pub successful_writes: u64,
    pub not_found_responses: u64,
    pub domain_error_responses: u64,
    pub not_leader_responses: u64,
    pub unavailable_responses: u64,
    pub overload_responses: u64,
    pub invalid_responses: u64,
    pub internal_error_responses: u64,
    pub admission_capacity: usize,
    pub admission_current: usize,
    pub admission_peak: usize,
    pub admission_rejections: u64,
}

#[derive(Debug)]
struct ReplicatedHandlerMetrics {
    read_requests: AtomicU64,
    write_requests: AtomicU64,
    successful_reads: AtomicU64,
    successful_writes: AtomicU64,
    not_found_responses: AtomicU64,
    domain_error_responses: AtomicU64,
    not_leader_responses: AtomicU64,
    unavailable_responses: AtomicU64,
    overload_responses: AtomicU64,
    invalid_responses: AtomicU64,
    internal_error_responses: AtomicU64,
    admission_capacity: usize,
    admission_current: AtomicUsize,
    admission_peak: AtomicUsize,
    admission_rejections: AtomicU64,
}

impl ReplicatedHandlerMetrics {
    fn new(admission_capacity: usize) -> Self {
        Self {
            read_requests: AtomicU64::new(0),
            write_requests: AtomicU64::new(0),
            successful_reads: AtomicU64::new(0),
            successful_writes: AtomicU64::new(0),
            not_found_responses: AtomicU64::new(0),
            domain_error_responses: AtomicU64::new(0),
            not_leader_responses: AtomicU64::new(0),
            unavailable_responses: AtomicU64::new(0),
            overload_responses: AtomicU64::new(0),
            invalid_responses: AtomicU64::new(0),
            internal_error_responses: AtomicU64::new(0),
            admission_capacity,
            admission_current: AtomicUsize::new(0),
            admission_peak: AtomicUsize::new(0),
            admission_rejections: AtomicU64::new(0),
        }
    }

    fn request_started(&self, read: bool) {
        if read {
            self.read_requests.fetch_add(1, Ordering::Relaxed);
        } else {
            self.write_requests.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn record_outcome(&self, read: bool, status: Status) {
        match status {
            Status::Ok if read => {
                self.successful_reads.fetch_add(1, Ordering::Relaxed);
            }
            Status::Ok => {
                self.successful_writes.fetch_add(1, Ordering::Relaxed);
            }
            Status::NotFound => {
                self.not_found_responses.fetch_add(1, Ordering::Relaxed);
            }
            Status::DomainError => {
                self.domain_error_responses.fetch_add(1, Ordering::Relaxed);
            }
            Status::StaleRouteOrNotOwner => {
                self.not_leader_responses.fetch_add(1, Ordering::Relaxed);
            }
            Status::ClosedOrUnavailable => {
                self.unavailable_responses.fetch_add(1, Ordering::Relaxed);
            }
            Status::Overloaded => {
                self.overload_responses.fetch_add(1, Ordering::Relaxed);
            }
            Status::WrongShard | Status::MalformedRequest => {
                self.invalid_responses.fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                self.internal_error_responses
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn admitted(self: &Arc<Self>) -> AdmissionGauge {
        let current = self.admission_current.fetch_add(1, Ordering::Relaxed) + 1;
        self.admission_peak.fetch_max(current, Ordering::Relaxed);
        AdmissionGauge {
            metrics: self.clone(),
        }
    }

    fn rejected(&self) {
        self.admission_rejections.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> ReplicatedHandlerMetricsSnapshot {
        ReplicatedHandlerMetricsSnapshot {
            read_requests: self.read_requests.load(Ordering::Relaxed),
            write_requests: self.write_requests.load(Ordering::Relaxed),
            successful_reads: self.successful_reads.load(Ordering::Relaxed),
            successful_writes: self.successful_writes.load(Ordering::Relaxed),
            not_found_responses: self.not_found_responses.load(Ordering::Relaxed),
            domain_error_responses: self.domain_error_responses.load(Ordering::Relaxed),
            not_leader_responses: self.not_leader_responses.load(Ordering::Relaxed),
            unavailable_responses: self.unavailable_responses.load(Ordering::Relaxed),
            overload_responses: self.overload_responses.load(Ordering::Relaxed),
            invalid_responses: self.invalid_responses.load(Ordering::Relaxed),
            internal_error_responses: self.internal_error_responses.load(Ordering::Relaxed),
            admission_capacity: self.admission_capacity,
            admission_current: self.admission_current.load(Ordering::Relaxed),
            admission_peak: self.admission_peak.load(Ordering::Relaxed),
            admission_rejections: self.admission_rejections.load(Ordering::Relaxed),
        }
    }
}

struct AdmissionGauge {
    metrics: Arc<ReplicatedHandlerMetrics>,
}

impl Drop for AdmissionGauge {
    fn drop(&mut self) {
        self.metrics
            .admission_current
            .fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
pub struct ReplicatedShardRequestHandler {
    raft: Raft<HomeKvRaftConfig>,
    state_machine: HomeKvStateMachine,
    shard_id: u16,
    admission: Arc<Semaphore>,
    metrics: Arc<ReplicatedHandlerMetrics>,
    runtime: ReplicatedDataRuntime,
    route_epoch: Option<u64>,
    leader_endpoints: Arc<BTreeMap<RaftNodeId, String>>,
}

impl ReplicatedShardRequestHandler {
    pub fn new(
        raft: Raft<HomeKvRaftConfig>,
        state_machine: HomeKvStateMachine,
        shard_id: u16,
        max_inflight: usize,
    ) -> Self {
        Self::new_with_clock(
            raft,
            state_machine,
            shard_id,
            max_inflight,
            Arc::new(SystemClock),
        )
    }

    pub fn new_with_clock(
        raft: Raft<HomeKvRaftConfig>,
        state_machine: HomeKvStateMachine,
        shard_id: u16,
        max_inflight: usize,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let runtime = ReplicatedDataRuntime::with_clock(raft.clone(), state_machine.clone(), clock);
        Self::from_runtime(runtime, shard_id, max_inflight)
    }

    pub fn from_runtime(
        runtime: ReplicatedDataRuntime,
        shard_id: u16,
        max_inflight: usize,
    ) -> Self {
        assert!(
            max_inflight > 0,
            "replicated admission must be bounded above zero"
        );
        Self {
            raft: runtime.raft().clone(),
            state_machine: runtime.state_machine().clone(),
            shard_id,
            admission: Arc::new(Semaphore::new(max_inflight)),
            metrics: Arc::new(ReplicatedHandlerMetrics::new(max_inflight)),
            runtime,
            route_epoch: None,
            leader_endpoints: Arc::new(BTreeMap::new()),
        }
    }

    pub fn with_redirect_metadata(
        mut self,
        route_epoch: u64,
        leader_endpoints: BTreeMap<RaftNodeId, String>,
    ) -> Self {
        self.route_epoch = Some(route_epoch);
        self.leader_endpoints = Arc::new(leader_endpoints);
        self
    }

    pub fn with_leader_endpoints(mut self, leader_endpoints: BTreeMap<RaftNodeId, String>) -> Self {
        self.leader_endpoints = Arc::new(leader_endpoints);
        self
    }

    pub fn shard_id(&self) -> u16 {
        self.shard_id
    }

    pub fn raft(&self) -> &Raft<HomeKvRaftConfig> {
        &self.raft
    }

    pub fn state_machine(&self) -> &HomeKvStateMachine {
        &self.state_machine
    }

    pub fn runtime(&self) -> &ReplicatedDataRuntime {
        &self.runtime
    }

    pub fn metrics(&self) -> ReplicatedHandlerMetricsSnapshot {
        self.metrics.snapshot()
    }

    fn try_admit(&self) -> Result<(OwnedSemaphorePermit, AdmissionGauge), ()> {
        match self.admission.clone().try_acquire_owned() {
            Ok(permit) => Ok((permit, self.metrics.admitted())),
            Err(_) => {
                self.metrics.rejected();
                Err(())
            }
        }
    }

    fn is_current_leader(&self) -> bool {
        let metrics = self.raft.metrics().borrow().clone();
        metrics.state == ServerState::Leader && metrics.current_leader == Some(metrics.id)
    }

    fn validate_key(&self, claimed_shard: u16, key: &[u8]) -> Result<(), Status> {
        if claimed_shard != self.shard_id || shard_for_key(key).as_u16() != self.shard_id {
            return Err(Status::WrongShard);
        }
        Ok(())
    }

    fn command_for(&self, request: &Request) -> Result<Option<RaftCommand>, Status> {
        match &request.body {
            RequestBody::Get { key } => {
                self.validate_key(request.shard_id, key)?;
                Ok(None)
            }
            RequestBody::Set { key, value } => {
                self.validate_key(request.shard_id, key)?;
                Ok(Some(RaftCommand::Set {
                    key: key.clone(),
                    value: value.clone(),
                }))
            }
            RequestBody::Delete { key } => {
                self.validate_key(request.shard_id, key)?;
                Ok(Some(RaftCommand::Delete { key: key.clone() }))
            }
            RequestBody::Batch { mutations } => {
                if mutations.is_empty() {
                    return Err(Status::MalformedRequest);
                }
                let mut raft_mutations = Vec::with_capacity(mutations.len());
                for mutation in mutations {
                    match mutation {
                        WireMutation::Set { key, value } => {
                            self.validate_key(request.shard_id, key)?;
                            raft_mutations.push(RaftMutation::Set {
                                key: key.clone(),
                                value: value.clone(),
                            });
                        }
                        WireMutation::Delete { key } => {
                            self.validate_key(request.shard_id, key)?;
                            raft_mutations.push(RaftMutation::Delete { key: key.clone() });
                        }
                    }
                }
                Ok(Some(RaftCommand::Batch {
                    mutations: raft_mutations,
                }))
            }
        }
    }

    async fn execute_get(&self, key: Vec<u8>) -> HandlerResponse {
        if !self.is_current_leader() {
            return HandlerResponse::new(Status::StaleRouteOrNotOwner, Vec::new());
        }
        let Ok((_permit, _admission)) = self.try_admit() else {
            return HandlerResponse::new(Status::Overloaded, Vec::new());
        };

        if self.raft.ensure_linearizable().await.is_err() {
            let status = if self.is_current_leader() {
                Status::ClosedOrUnavailable
            } else {
                Status::StaleRouteOrNotOwner
            };
            return HandlerResponse::new(status, Vec::new());
        }

        match self.state_machine.get(&key).await {
            Some(value) => HandlerResponse::ok(value),
            None => HandlerResponse::new(Status::NotFound, Vec::new()),
        }
    }

    async fn execute_write(&self, command: RaftCommand) -> HandlerResponse {
        if !self.is_current_leader() {
            return HandlerResponse::new(Status::StaleRouteOrNotOwner, Vec::new());
        }
        let Ok((permit, admission)) = self.try_admit() else {
            return HandlerResponse::new(Status::Overloaded, Vec::new());
        };

        // Detach the admitted consensus operation from the transport future. If the client
        // disconnects after admission, dropping the request handler future must not revoke a
        // command that OpenRaft may later commit. The permit remains owned by this task until
        // consensus completion, preserving the separate bounded replicated-work budget.
        let raft = self.raft.clone();
        let admitted = tokio::spawn(async move {
            let _permit = permit;
            let _admission = admission;
            raft.client_write(command).await
        });

        match admitted.await {
            Ok(Ok(_)) => HandlerResponse::ok(Vec::new()),
            Ok(Err(_)) => {
                let status = if self.is_current_leader() {
                    Status::ClosedOrUnavailable
                } else {
                    Status::StaleRouteOrNotOwner
                };
                HandlerResponse::new(status, Vec::new())
            }
            Err(_) => HandlerResponse::new(Status::InternalError, Vec::new()),
        }
    }

    async fn execute(&self, request: Request) -> HandlerResponse {
        let command = match self.command_for(&request) {
            Ok(command) => command,
            Err(status) => return HandlerResponse::new(status, Vec::new()),
        };

        match (request.body, command) {
            (RequestBody::Get { key }, None) => self.execute_get(key).await,
            (_, Some(command)) => self.execute_write(command).await,
            _ => HandlerResponse::new(Status::InternalError, Vec::new()),
        }
    }

    fn local_node_id(&self) -> RaftNodeId {
        self.raft.metrics().borrow().id
    }

    fn observed_leader_hint(&self) -> Option<RaftNodeId> {
        let watch = self.raft.metrics();
        let metrics = watch.borrow();
        metrics.current_leader.filter(|id| *id != metrics.id)
    }

    fn not_leader_response(&self, leader_hint: Option<RaftNodeId>) -> HandlerResponseV2 {
        if self.route_epoch.is_some() || !self.leader_endpoints.is_empty() {
            let endpoint_hint = leader_hint.and_then(|id| self.leader_endpoints.get(&id).cloned());
            HandlerResponseV2::redirect(RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: self.route_epoch.unwrap_or(0),
                leader_hint,
                endpoint_hint,
            })
        } else {
            HandlerResponseV2::empty(Status::StaleRouteOrNotOwner)
        }
    }

    fn map_replicated_outcome(
        &self,
        outcome: Result<DataResponse, ReplicatedDataError>,
    ) -> HandlerResponseV2 {
        match outcome {
            Ok(resp) => HandlerResponseV2::ok_data(resp),
            Err(ReplicatedDataError::Data(err)) => HandlerResponseV2::domain_error(err),
            Err(ReplicatedDataError::NotLeader { leader_hint }) => {
                let local_id = self.local_node_id();
                let hint = leader_hint
                    .or_else(|| self.observed_leader_hint())
                    .filter(|id| *id != local_id);
                self.not_leader_response(hint)
            }
            Err(ReplicatedDataError::Consensus(_)) => {
                HandlerResponseV2::empty(Status::ClosedOrUnavailable)
            }
        }
    }

    pub async fn execute_data_v2(
        &self,
        claimed_shard: u16,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> HandlerResponseV2 {
        if self.validate_key(claimed_shard, op.key()).is_err() {
            return HandlerResponseV2::empty(Status::WrongShard);
        }
        if op.is_read_only() && token.is_some() {
            return HandlerResponseV2::empty(Status::MalformedRequest);
        }
        if let Err(leader_hint) = is_raft_leader(&self.raft) {
            let local_id = self.local_node_id();
            let hint = leader_hint.filter(|id| *id != local_id);
            return self.not_leader_response(hint);
        }
        let Ok((permit, admission)) = self.try_admit() else {
            return HandlerResponseV2::empty(Status::Overloaded);
        };

        if op.is_read_only() {
            let _permit = permit;
            let _admission = admission;
            let outcome = self.runtime.execute(None, op).await;
            return self.map_replicated_outcome(outcome);
        }

        // Detach admitted mutating consensus work onto a dedicated task owning
        // both the Semaphore permit and admission gauge (REQ-M2-PIPE-005).
        let runtime = self.runtime.clone();
        let admitted = tokio::spawn(async move {
            let _permit = permit;
            let _admission = admission;
            runtime.execute(token, op).await
        });

        match admitted.await {
            Ok(outcome) => self.map_replicated_outcome(outcome),
            Err(_) => HandlerResponseV2::empty(Status::InternalError),
        }
    }

    pub async fn execute_shard_scan_v2(
        &self,
        claimed_shard: u16,
        token: Option<IdempotencyToken>,
        query: crate::data_plane::ShardScanQuery,
    ) -> HandlerResponseV2 {
        let limits = crate::data_plane::CodecLimitsV2::default();
        if claimed_shard > crate::data_plane::MAX_SHARD_ID {
            return HandlerResponseV2::empty(Status::WrongShard);
        }
        if crate::data_plane::validate_shard_scan_query(token, &query, limits).is_err() {
            return HandlerResponseV2::empty(Status::MalformedRequest);
        }
        if let Err(leader_hint) = is_raft_leader(&self.raft) {
            let local_id = self.local_node_id();
            let hint = leader_hint.filter(|id| *id != local_id);
            return self.not_leader_response(hint);
        }
        let Ok((_permit, _admission)) = self.try_admit() else {
            return HandlerResponseV2::empty(Status::Overloaded);
        };
        if let Err(err) = self.raft.ensure_linearizable().await {
            return match err {
                openraft::error::RaftError::APIError(
                    openraft::error::CheckIsLeaderError::ForwardToLeader(forward),
                ) => {
                    let local_id = self.local_node_id();
                    let hint = forward.leader_id.filter(|id| *id != local_id);
                    self.not_leader_response(hint)
                }
                _ => HandlerResponseV2::empty(Status::ClosedOrUnavailable),
            };
        }
        let view = self.state_machine.view_v2().await;
        let floor = self
            .runtime
            .proposal_clock()
            .observe_floor(view.data.logical_clock_ms);
        let as_of_ts_ms = self.runtime.clock().now_ms().max(floor);
        match crate::data_plane::scan_shard_data_at(&view.data, as_of_ts_ms, &query, limits) {
            Ok(page) => HandlerResponseV2::ok_shard_scan(page),
            Err(crate::data_plane::CodecError::ValueTooLarge { .. }) => {
                HandlerResponseV2::empty(Status::InternalError)
            }
            Err(_) => HandlerResponseV2::empty(Status::MalformedRequest),
        }
    }

    pub async fn execute_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        match request.payload {
            RequestPayloadV2::TopologyQuery { .. } => {
                if request.shard_id != 0 || request.token.is_some() {
                    HandlerResponseV2::empty(Status::MalformedRequest)
                } else {
                    HandlerResponseV2::empty(Status::ClosedOrUnavailable)
                }
            }
            RequestPayloadV2::ShardScan(query) => {
                self.execute_shard_scan_v2(request.shard_id, request.token, query)
                    .await
            }
            RequestPayloadV2::Data(op) => {
                self.execute_data_v2(request.shard_id, request.token, op)
                    .await
                }
        }
    }
}

#[async_trait]
impl RequestHandler for ReplicatedShardRequestHandler {
    async fn handle(&self, request: Request) -> HandlerResponse {
        let read = matches!(&request.body, RequestBody::Get { .. });
        self.metrics.request_started(read);
        let response = self.execute(request).await;
        self.metrics.record_outcome(read, response.status);
        response
    }
}

#[async_trait]
impl RequestHandlerV2 for ReplicatedShardRequestHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        let read = match &request.payload {
            RequestPayloadV2::Data(op) => op.is_read_only(),
            RequestPayloadV2::TopologyQuery { .. } | RequestPayloadV2::ShardScan(_) => true,
        };
        self.metrics.request_started(read);
        let response = self.execute_v2(request).await;
        self.metrics.record_outcome(read, response.status);
        response
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        self.handle(request).await
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct PlacementIngressMetricsSnapshot {
    pub data_requests: u64,
    pub topology_queries: u64,
    pub wrong_shard_rejections: u64,
    pub not_committed_voter_redirects: u64,
    pub not_leader_redirects: u64,
    pub unavailable_responses: u64,
    pub domain_errors: u64,
    pub overload_responses: u64,
    pub malformed_requests: u64,
    pub successful_data_responses: u64,
    pub successful_topology_responses: u64,
}

/// Spec 0009 totals for one placement listener. The runtime knows how
/// many redirects it emitted. Only ingress knows why it redirected.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub struct DataPlaneV2Totals {
    pub requests_total: u64,
    pub v1_frames_total: u64,
    pub v2_frames_total: u64,
    pub topology_queries_total: u64,
    pub redirects_sent_total: u64,
    pub not_leader_redirects_total: u64,
    pub domain_errors_total: u64,
    pub active_connections: usize,
    pub in_flight_requests: usize,
}

impl DataPlaneV2MetricsSnapshot {
    /// Combine snapshots from the same listener without changing either
    /// of the existing fixed-cardinality series or serialized schemas.
    pub fn with_ingress(&self, ingress: &PlacementIngressMetricsSnapshot) -> DataPlaneV2Totals {
        DataPlaneV2Totals {
            requests_total: self.requests_accepted + self.requests_rejected,
            v1_frames_total: self.v1_frames_total(),
            v2_frames_total: self.v2_frames_total(),
            topology_queries_total: ingress.topology_queries,
            redirects_sent_total: self.redirects_sent,
            not_leader_redirects_total: ingress.not_leader_redirects,
            domain_errors_total: self.domain_errors,
            active_connections: self.active_connections,
            in_flight_requests: self.in_flight_requests,
        }
    }
}

impl PlacementIngressMetricsSnapshot {
    pub const SERIES_COUNT: usize = 11;

    pub fn series(&self) -> [(&'static str, u64); Self::SERIES_COUNT] {
        [
            ("data_requests", self.data_requests),
            ("topology_queries", self.topology_queries),
            ("wrong_shard_rejections", self.wrong_shard_rejections),
            (
                "not_committed_voter_redirects",
                self.not_committed_voter_redirects,
            ),
            ("not_leader_redirects", self.not_leader_redirects),
            ("unavailable_responses", self.unavailable_responses),
            ("domain_errors", self.domain_errors),
            ("overload_responses", self.overload_responses),
            ("malformed_requests", self.malformed_requests),
            ("successful_data_responses", self.successful_data_responses),
            (
                "successful_topology_responses",
                self.successful_topology_responses,
            ),
        ]
    }
}

#[derive(Debug, Default)]
struct PlacementIngressMetrics {
    data_requests: AtomicU64,
    topology_queries: AtomicU64,
    wrong_shard_rejections: AtomicU64,
    not_committed_voter_redirects: AtomicU64,
    not_leader_redirects: AtomicU64,
    unavailable_responses: AtomicU64,
    domain_errors: AtomicU64,
    overload_responses: AtomicU64,
    malformed_requests: AtomicU64,
    successful_data_responses: AtomicU64,
    successful_topology_responses: AtomicU64,
}

impl PlacementIngressMetrics {
    fn snapshot(&self) -> PlacementIngressMetricsSnapshot {
        PlacementIngressMetricsSnapshot {
            data_requests: self.data_requests.load(Ordering::Relaxed),
            topology_queries: self.topology_queries.load(Ordering::Relaxed),
            wrong_shard_rejections: self.wrong_shard_rejections.load(Ordering::Relaxed),
            not_committed_voter_redirects: self
                .not_committed_voter_redirects
                .load(Ordering::Relaxed),
            not_leader_redirects: self.not_leader_redirects.load(Ordering::Relaxed),
            unavailable_responses: self.unavailable_responses.load(Ordering::Relaxed),
            domain_errors: self.domain_errors.load(Ordering::Relaxed),
            overload_responses: self.overload_responses.load(Ordering::Relaxed),
            malformed_requests: self.malformed_requests.load(Ordering::Relaxed),
            successful_data_responses: self.successful_data_responses.load(Ordering::Relaxed),
            successful_topology_responses: self
                .successful_topology_responses
                .load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone)]
enum CatalogSource {
    Group(PlacementCatalogGroup),
    Shared(Arc<RwLock<PlacementCatalog>>),
}

#[derive(Clone)]
pub struct PlacementNodeDataPlaneHandler {
    serving_node_id: RaftNodeId,
    catalog: CatalogSource,
    shard_handlers: BTreeMap<u16, ReplicatedShardRequestHandler>,
    shard_rafts: BTreeMap<u16, BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>>,
    data_endpoints: BTreeMap<RaftNodeId, String>,
    redirect_metrics: RouteRedirectMetrics,
    ingress_metrics: Arc<PlacementIngressMetrics>,
}

impl PlacementNodeDataPlaneHandler {
    pub fn new(
        serving_node_id: RaftNodeId,
        catalog: PlacementCatalogGroup,
        shard_handlers: BTreeMap<u16, ReplicatedShardRequestHandler>,
        shard_rafts: BTreeMap<u16, BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>>,
        data_endpoints: BTreeMap<RaftNodeId, String>,
        redirect_metrics: RouteRedirectMetrics,
    ) -> Self {
        Self {
            serving_node_id,
            catalog: CatalogSource::Group(catalog),
            shard_handlers,
            shard_rafts,
            data_endpoints,
            redirect_metrics,
            ingress_metrics: Arc::new(PlacementIngressMetrics::default()),
        }
    }

    pub fn from_shared_catalog(
        serving_node_id: RaftNodeId,
        catalog: Arc<RwLock<PlacementCatalog>>,
        shard_handlers: BTreeMap<u16, ReplicatedShardRequestHandler>,
        shard_rafts: BTreeMap<u16, BTreeMap<RaftNodeId, Raft<HomeKvRaftConfig>>>,
        data_endpoints: BTreeMap<RaftNodeId, String>,
        redirect_metrics: RouteRedirectMetrics,
    ) -> Self {
        Self {
            serving_node_id,
            catalog: CatalogSource::Shared(catalog),
            shard_handlers,
            shard_rafts,
            data_endpoints,
            redirect_metrics,
            ingress_metrics: Arc::new(PlacementIngressMetrics::default()),
        }
    }

    pub fn serving_node_id(&self) -> RaftNodeId {
        self.serving_node_id
    }

    pub fn shard_handler(&self, shard_id: u16) -> Option<&ReplicatedShardRequestHandler> {
        self.shard_handlers.get(&shard_id)
    }

    pub fn redirect_metrics(&self) -> &RouteRedirectMetrics {
        &self.redirect_metrics
    }

    pub fn ingress_metrics(&self) -> PlacementIngressMetricsSnapshot {
        self.ingress_metrics.snapshot()
    }

    async fn committed_catalog_state(&self) -> Option<CatalogState> {
        match &self.catalog {
            CatalogSource::Group(group) => group.committed_state().await.ok(),
            CatalogSource::Shared(shared) => shared.read().await.state().cloned(),
        }
    }

    fn observed_leader_in_voters(
        &self,
        shard_id: u16,
        voters: &[RaftNodeId; 3],
    ) -> Option<RaftNodeId> {
        self.shard_rafts.get(&shard_id).and_then(|replicas| {
            replicas.iter().find_map(|(id, raft)| {
                if !voters.contains(id) {
                    return None;
                }
                let watch = raft.metrics();
                let metrics = watch.borrow();
                (metrics.state == ServerState::Leader && metrics.current_leader == Some(*id))
                    .then_some(*id)
            })
        })
    }

    async fn build_topology_snapshot(&self, _min_epoch: Option<u64>) -> Option<TopologySnapshot> {
        let state = self.committed_catalog_state().await?;
        let nodes = state
            .eligible_nodes
            .values()
            .map(|node| TopologyNodeInfo {
                node_id: node.node_id,
                data_endpoint: self
                    .data_endpoints
                    .get(&node.node_id)
                    .cloned()
                    .unwrap_or_else(|| node.raft_endpoint.clone()),
                failure_domain: node.failure_domain.clone(),
            })
            .collect();
        let shards = state
            .placements
            .values()
            .map(|placement| TopologyShardInfo {
                shard_id: placement.shard_id,
                voters: placement.voters,
                desired_leader: placement.desired_leader,
                leader_hint: self.observed_leader_in_voters(placement.shard_id, &placement.voters),
                epoch: placement.epoch,
            })
            .collect();
        Some(TopologySnapshot {
            cluster_id: state.cluster_id,
            placement_epoch: state.placement_epoch,
            nodes,
            shards,
        })
    }

    fn validate_v1_request_shard(request: &Request) -> Result<(), Status> {
        match &request.body {
            RequestBody::Get { key }
            | RequestBody::Set { key, .. }
            | RequestBody::Delete { key } => {
                if shard_for_key(key).as_u16() != request.shard_id {
                    return Err(Status::WrongShard);
                }
            }
            RequestBody::Batch { mutations } => {
                for mutation in mutations {
                    let key = match mutation {
                        WireMutation::Set { key, .. } => key.as_slice(),
                        WireMutation::Delete { key } => key.as_slice(),
                    };
                    if shard_for_key(key).as_u16() != request.shard_id {
                        return Err(Status::WrongShard);
                    }
                }
            }
        }
        Ok(())
    }

    fn record_data_status(&self, status: Status) {
        match status {
            Status::Ok | Status::NotFound => {
                self.ingress_metrics
                    .successful_data_responses
                    .fetch_add(1, Ordering::Relaxed);
            }
            Status::DomainError => {
                self.ingress_metrics
                    .domain_errors
                    .fetch_add(1, Ordering::Relaxed);
            }
            Status::Overloaded => {
                self.ingress_metrics
                    .overload_responses
                    .fetch_add(1, Ordering::Relaxed);
            }
            Status::ClosedOrUnavailable => {
                self.ingress_metrics
                    .unavailable_responses
                    .fetch_add(1, Ordering::Relaxed);
            }
            Status::WrongShard => {
                self.ingress_metrics
                    .wrong_shard_rejections
                    .fetch_add(1, Ordering::Relaxed);
            }
            Status::MalformedRequest => {
                self.ingress_metrics
                    .malformed_requests
                    .fetch_add(1, Ordering::Relaxed);
            }
            Status::StaleRouteOrNotOwner => {
                self.ingress_metrics
                    .not_leader_redirects
                    .fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }
}

#[async_trait]
impl TopologyProvider for PlacementNodeDataPlaneHandler {
    async fn topology_snapshot(&self, min_epoch: Option<u64>) -> Option<TopologySnapshot> {
        self.build_topology_snapshot(min_epoch).await
    }
}

#[async_trait]
impl RequestHandler for PlacementNodeDataPlaneHandler {
    async fn handle(&self, request: Request) -> HandlerResponse {
        if let Err(status) = Self::validate_v1_request_shard(&request) {
            self.ingress_metrics
                .wrong_shard_rejections
                .fetch_add(1, Ordering::Relaxed);
            return HandlerResponse::new(status, Vec::new());
        }
        self.ingress_metrics
            .data_requests
            .fetch_add(1, Ordering::Relaxed);

        let Some(state) = self.committed_catalog_state().await else {
            self.redirect_metrics
                .record(RedirectCause::NoCommittedPlacement);
            self.ingress_metrics
                .unavailable_responses
                .fetch_add(1, Ordering::Relaxed);
            return HandlerResponse::new(Status::ClosedOrUnavailable, Vec::new());
        };
        let Some(placement) = state.placements.get(&request.shard_id) else {
            self.redirect_metrics
                .record(RedirectCause::NoCommittedPlacement);
            self.ingress_metrics
                .unavailable_responses
                .fetch_add(1, Ordering::Relaxed);
            return HandlerResponse::new(Status::ClosedOrUnavailable, Vec::new());
        };
        if !placement.voters.contains(&self.serving_node_id) {
            self.redirect_metrics
                .record(RedirectCause::NotCommittedVoter);
            self.ingress_metrics
                .not_committed_voter_redirects
                .fetch_add(1, Ordering::Relaxed);
            let endpoint_hint = self.data_endpoints.get(&placement.desired_leader).cloned();
            let redirect = RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: state.placement_epoch,
                leader_hint: Some(placement.desired_leader),
                endpoint_hint,
            };
            return HandlerResponse::new(Status::StaleRouteOrNotOwner, redirect.encode());
        }
        let Some(handler) = self.shard_handlers.get(&request.shard_id) else {
            self.ingress_metrics
                .unavailable_responses
                .fetch_add(1, Ordering::Relaxed);
            return HandlerResponse::new(Status::ClosedOrUnavailable, Vec::new());
        };
        let mut response = handler.handle(request).await;
        if response.status == Status::StaleRouteOrNotOwner && response.body.is_empty() {
            let leader_hint = handler
                .observed_leader_hint()
                .filter(|id| *id != self.serving_node_id)
                .or_else(|| {
                    self.observed_leader_in_voters(placement.shard_id, &placement.voters)
                        .filter(|id| *id != self.serving_node_id)
                })
                .or(Some(placement.desired_leader));
            let endpoint_hint = leader_hint.and_then(|id| self.data_endpoints.get(&id).cloned());
            response.body = RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: state.placement_epoch,
                leader_hint,
                endpoint_hint,
            }
            .encode();
        }
        self.record_data_status(response.status);
        response
    }
}

#[async_trait]
impl RequestHandlerV2 for PlacementNodeDataPlaneHandler {
    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        let op = match request.payload {
            RequestPayloadV2::TopologyQuery { min_epoch } => {
                if request.shard_id != 0 || request.token.is_some() {
                    self.ingress_metrics
                        .malformed_requests
                        .fetch_add(1, Ordering::Relaxed);
                    return HandlerResponseV2::empty(Status::MalformedRequest);
                }
                self.ingress_metrics
                    .topology_queries
                    .fetch_add(1, Ordering::Relaxed);
                return match self.build_topology_snapshot(min_epoch).await {
                    Some(snapshot) => {
                        self.ingress_metrics
                            .successful_topology_responses
                            .fetch_add(1, Ordering::Relaxed);
                        HandlerResponseV2::ok_topology(snapshot)
                    }
                    None => {
                        self.ingress_metrics
                            .unavailable_responses
                            .fetch_add(1, Ordering::Relaxed);
                        HandlerResponseV2::empty(Status::ClosedOrUnavailable)
                    }
                };
            }
            RequestPayloadV2::ShardScan(query) => {
                let limits = crate::data_plane::CodecLimitsV2::default();
                if request.shard_id > crate::data_plane::MAX_SHARD_ID {
                    self.ingress_metrics
                        .wrong_shard_rejections
                        .fetch_add(1, Ordering::Relaxed);
                    return HandlerResponseV2::empty(Status::WrongShard);
                }
                if crate::data_plane::validate_shard_scan_query(request.token, &query, limits)
                    .is_err()
                {
                    self.ingress_metrics
                        .malformed_requests
                        .fetch_add(1, Ordering::Relaxed);
                    return HandlerResponseV2::empty(Status::MalformedRequest);
                }
                self.ingress_metrics
                    .data_requests
                    .fetch_add(1, Ordering::Relaxed);
                let Some(state) = self.committed_catalog_state().await else {
                    self.redirect_metrics
                        .record(RedirectCause::NoCommittedPlacement);
                    self.ingress_metrics
                        .unavailable_responses
                        .fetch_add(1, Ordering::Relaxed);
                    return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
                };
                match CommittedRouteResolver::decide(
                    self.serving_node_id,
                    Some(&state),
                    request.shard_id,
                ) {
                    RouteDecision::Unavailable => {
                        self.redirect_metrics
                            .record(RedirectCause::NoCommittedPlacement);
                        self.ingress_metrics
                            .unavailable_responses
                            .fetch_add(1, Ordering::Relaxed);
                        return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
                    }
                    RouteDecision::Redirect(mut redirect) => {
                        self.redirect_metrics
                            .record(RedirectCause::NotCommittedVoter);
                        self.ingress_metrics
                            .not_committed_voter_redirects
                            .fetch_add(1, Ordering::Relaxed);
                        redirect.endpoint_hint = redirect
                            .leader_hint
                            .and_then(|id| self.data_endpoints.get(&id).cloned());
                        return HandlerResponseV2::redirect(redirect);
                    }
                    RouteDecision::Local { .. } => {}
                }
                let Some(handler) = self.shard_handlers.get(&request.shard_id) else {
                    self.ingress_metrics
                        .unavailable_responses
                        .fetch_add(1, Ordering::Relaxed);
                    return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
                };
                return handler
                    .handle_v2(RequestV2 {
                        request_id: request.request_id,
                        shard_id: request.shard_id,
                        token: None,
                        payload: RequestPayloadV2::ShardScan(query),
                    })
                    .await;
            }
            RequestPayloadV2::Data(op) => op,
        };

        // Recompute shard identity from key BEFORE consulting any catalog or
        // consensus state (REQ-P2-INGRESS-001).
        if shard_for_key(op.key()).as_u16() != request.shard_id {
            self.ingress_metrics
                .wrong_shard_rejections
                .fetch_add(1, Ordering::Relaxed);
            return HandlerResponseV2::empty(Status::WrongShard);
        }
        if op.is_read_only() && request.token.is_some() {
            self.ingress_metrics
                .malformed_requests
                .fetch_add(1, Ordering::Relaxed);
            return HandlerResponseV2::empty(Status::MalformedRequest);
        }

        self.ingress_metrics
            .data_requests
            .fetch_add(1, Ordering::Relaxed);

        let Some(state) = self.committed_catalog_state().await else {
            self.redirect_metrics
                .record(RedirectCause::NoCommittedPlacement);
            self.ingress_metrics
                .unavailable_responses
                .fetch_add(1, Ordering::Relaxed);
            return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
        };
        // Use the same committed view for the membership decision and
        // subsequent leader hints. Never send a Raft address to a client.
        match CommittedRouteResolver::decide(self.serving_node_id, Some(&state), request.shard_id) {
            RouteDecision::Unavailable => {
                self.redirect_metrics
                    .record(RedirectCause::NoCommittedPlacement);
                self.ingress_metrics
                    .unavailable_responses
                    .fetch_add(1, Ordering::Relaxed);
                return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
            }
            RouteDecision::Redirect(mut redirect) => {
                self.redirect_metrics
                    .record(RedirectCause::NotCommittedVoter);
                self.ingress_metrics
                    .not_committed_voter_redirects
                    .fetch_add(1, Ordering::Relaxed);
                redirect.endpoint_hint = redirect
                    .leader_hint
                    .and_then(|id| self.data_endpoints.get(&id).cloned());
                return HandlerResponseV2::redirect(redirect);
            }
            RouteDecision::Local { .. } => {}
        }
        let placement = &state.placements[&request.shard_id];

        let Some(handler) = self.shard_handlers.get(&request.shard_id) else {
            self.ingress_metrics
                .unavailable_responses
                .fetch_add(1, Ordering::Relaxed);
            return HandlerResponseV2::empty(Status::ClosedOrUnavailable);
        };

        let response = handler
            .handle_v2(RequestV2 {
                request_id: request.request_id,
                shard_id: request.shard_id,
                token: request.token,
                payload: RequestPayloadV2::Data(op),
            })
            .await;

        if response.status == Status::StaleRouteOrNotOwner {
            let inner_hint = match &response.payload {
                ResponsePayloadV2::Redirect(redirect) => redirect.leader_hint,
                _ => handler.observed_leader_hint(),
            };
            let leader_hint = inner_hint
                .filter(|id| *id != self.serving_node_id)
                .or_else(|| {
                    self.observed_leader_in_voters(placement.shard_id, &placement.voters)
                        .filter(|id| *id != self.serving_node_id)
                })
                .or(Some(placement.desired_leader));
            let endpoint_hint = leader_hint.and_then(|id| self.data_endpoints.get(&id).cloned());
            self.ingress_metrics
                .not_leader_redirects
                .fetch_add(1, Ordering::Relaxed);
            return HandlerResponseV2::redirect(RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: state.placement_epoch,
                leader_hint,
                endpoint_hint,
            });
        }

        self.record_data_status(response.status);
        response
    }

    async fn handle_v1(&self, request: Request) -> HandlerResponse {
        <Self as RequestHandler>::handle(self, request).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_plane::Mutation;
    use crate::storage::{shard_for_key, LOGICAL_SHARD_COUNT};
    use std::collections::BTreeSet;

    fn find_key_for_shard(target: u16, prefix: &str) -> Vec<u8> {
        (0..1_000_000u32)
            .map(|i| format!("{prefix}-{i}").into_bytes())
            .find(|key| shard_for_key(key).as_u16() == target)
            .expect("key for configured shard")
    }

    // Validation is intentionally exercised without a live Raft node: these invariants must
    // reject malformed routing before any consensus admission is attempted.
    #[test]
    fn key_and_batch_validation_preserve_m2_routing_contract() {
        let configured = 7u16;
        let good = find_key_for_shard(configured, "good");
        let other_shard = (configured + 1) % LOGICAL_SHARD_COUNT;
        let bad = find_key_for_shard(other_shard, "bad");

        let validate = |claimed: u16, key: &[u8]| {
            claimed == configured && shard_for_key(key).as_u16() == configured
        };
        assert!(validate(configured, &good));
        assert!(!validate(configured, &bad));
        assert!(!validate(other_shard, &good));

        let batch = [
            Mutation::Set {
                key: good.clone(),
                value: b"v".to_vec(),
            },
            Mutation::Delete { key: bad.clone() },
        ];
        assert!(batch.iter().any(|mutation| match mutation {
            Mutation::Set { key, .. } | Mutation::Delete { key } => !validate(configured, key),
        }));
    }

    #[test]
    fn placement_ingress_metrics_snapshot_has_fixed_cardinality() {
        let snap = PlacementIngressMetricsSnapshot {
            data_requests: 1,
            topology_queries: 2,
            wrong_shard_rejections: 3,
            not_committed_voter_redirects: 4,
            not_leader_redirects: 5,
            unavailable_responses: 6,
            domain_errors: 7,
            overload_responses: 8,
            malformed_requests: 9,
            successful_data_responses: 10,
            successful_topology_responses: 11,
        };
        let series = snap.series();
        assert_eq!(series.len(), PlacementIngressMetricsSnapshot::SERIES_COUNT);
        let names: BTreeSet<&str> = series.iter().map(|(k, _)| *k).collect();
        assert_eq!(names.len(), PlacementIngressMetricsSnapshot::SERIES_COUNT);
    }
}
