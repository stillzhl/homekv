//! Shared traits decoupling single-node serving from distributed backends.

use std::sync::Arc;

use async_trait::async_trait;

use crate::cluster::types::{ClusterBackendKind, RouteDecision};
use crate::data_plane::TopologySnapshot;
use crate::data_plane_runtime::RequestHandlerV2;

/// Resolves whether the local node may serve a request for `shard_id`.
///
/// Implemented by:
/// - `crate::routing::CommittedRouteResolver` (`cluster-raft`)
/// - `crate::cluster::actor::ActorClusterNode` (`cluster-actor`)
/// - custom test judges in single-node builds
#[async_trait]
pub trait ShardRouteJudge: Send + Sync + 'static {
    async fn resolve_shard(&self, shard_id: u16) -> RouteDecision;
}

/// Uniform ingress lifecycle facade across single-node, Raft, and Actor nodes.
#[async_trait]
pub trait ClusterIngressNode: Send + Sync {
    fn backend_kind(&self) -> ClusterBackendKind;

    fn data_plane_handler(&self) -> Arc<dyn RequestHandlerV2>;

    async fn topology_snapshot(&self, min_epoch: Option<u64>) -> Option<TopologySnapshot>;

    async fn shutdown(&self) -> Result<(), String>;
}
