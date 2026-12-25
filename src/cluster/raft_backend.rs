//! Adapter bridging the traditional OpenRaft `cluster-raft` engine onto the
//! cluster-neutral [`crate::cluster::traits`] SPI without modifying any
//! `symbolics`-verified Raft or routing module.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;

use crate::cluster::traits::{ClusterIngressNode, ShardRouteJudge};
use crate::cluster::types::{ClusterBackendKind, RouteDecision};
use crate::data_model::Clock;
use crate::data_plane::TopologySnapshot;
use crate::data_plane_runtime::{RequestHandlerV2, TopologyProvider};
use crate::placement_node::PlacementNode;
use crate::raft::RaftNodeId;
use crate::raft_data_plane::PlacementNodeDataPlaneHandler;
use crate::routing::CommittedRouteResolver;

#[async_trait]
impl ShardRouteJudge for CommittedRouteResolver {
    async fn resolve_shard(&self, shard_id: u16) -> RouteDecision {
        self.resolve(shard_id).await
    }
}

/// Wraps a [`PlacementNode`] as a [`ClusterIngressNode`].
pub struct RaftClusterIngress {
    node: Mutex<Option<PlacementNode>>,
    handler: Arc<PlacementNodeDataPlaneHandler>,
    topology: Arc<dyn TopologyProvider>,
}

impl RaftClusterIngress {
    pub fn new(
        node: PlacementNode,
        serving_node_id: RaftNodeId,
        data_endpoints: BTreeMap<RaftNodeId, String>,
        max_inflight_per_shard: usize,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let handler = Arc::new(node.data_plane_handler(
            serving_node_id,
            data_endpoints,
            max_inflight_per_shard,
            clock,
        ));
        let topology: Arc<dyn TopologyProvider> = handler.clone();
        Self {
            node: Mutex::new(Some(node)),
            handler,
            topology,
        }
    }

    pub fn placement_handler(&self) -> &Arc<PlacementNodeDataPlaneHandler> {
        &self.handler
    }
}

#[async_trait]
impl ClusterIngressNode for RaftClusterIngress {
    fn backend_kind(&self) -> ClusterBackendKind {
        ClusterBackendKind::Raft
    }

    fn data_plane_handler(&self) -> Arc<dyn RequestHandlerV2> {
        self.handler.clone()
    }

    async fn topology_snapshot(&self, min_epoch: Option<u64>) -> Option<TopologySnapshot> {
        self.topology.topology_snapshot(min_epoch).await
    }

    async fn shutdown(&self) -> Result<(), String> {
        let node = self.node.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(node) = node {
            node.shutdown();
        }
        Ok(())
    }
}
