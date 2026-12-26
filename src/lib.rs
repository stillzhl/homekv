pub mod client;
pub mod cluster;
pub mod common;
pub mod data_model;
pub mod data_plane;
pub mod data_plane_adapter;
pub mod data_plane_runtime;
pub mod resp_gateway;
pub mod security;
pub mod single_node;
pub mod storage;

#[cfg(feature = "gossip")]
pub mod consistent_hash;
#[cfg(feature = "gossip")]
pub mod honey_bees;

#[cfg(feature = "cluster-raft")]
pub mod group_admission;
#[cfg(feature = "cluster-raft")]
pub mod group_registry;
#[cfg(feature = "cluster-raft")]
pub mod group_runtime;
#[cfg(feature = "cluster-raft")]
pub mod group_transport;
#[cfg(feature = "cluster-raft")]
pub mod movement;
#[cfg(feature = "cluster-raft")]
pub mod movement_admission;
#[cfg(feature = "cluster-raft")]
pub mod placement;
#[cfg(not(feature = "cluster-raft"))]
pub mod placement {
    pub use crate::cluster::PlacementEpoch;
}
#[cfg(feature = "cluster-raft")]
pub mod placement_metrics;
#[cfg(feature = "cluster-raft")]
pub mod placement_node;
#[cfg(feature = "cluster-raft")]
pub mod placement_raft;
#[cfg(feature = "cluster-raft")]
pub mod raft;
#[cfg(not(feature = "cluster-raft"))]
pub mod raft {
    pub use crate::cluster::ClusterNodeId as RaftNodeId;
}
#[cfg(feature = "cluster-raft")]
pub mod raft_data_plane;
#[cfg(feature = "cluster-raft")]
pub mod raft_network;
#[cfg(feature = "cluster-raft")]
pub mod raft_observability;
#[cfg(feature = "cluster-raft")]
pub mod raft_storage;
#[cfg(feature = "cluster-raft")]
pub mod raft_transport;
#[cfg(feature = "cluster-raft")]
pub mod rebalance;
#[cfg(feature = "cluster-raft")]
pub mod routing;
#[cfg(not(feature = "cluster-raft"))]
pub mod routing {
    pub use crate::cluster::{RouteDecision, RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};
}
