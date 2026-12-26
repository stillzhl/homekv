//! Distributed cluster abstraction boundary for HomeKV.
//!
//! Single-node storage, wire framing, runtime serving, and client SDK modules
//! depend only on this boundary (`ClusterNodeId`, `PlacementEpoch`,
//! `RouteRedirect`, `RouteDecision`, `ShardRouteJudge`, and
//! `ClusterIngressNode`). Distributed implementations are compiled conditionally
//! via Cargo feature flags:
//!
//! - `--no-default-features` / `--features single-node`: zero distributed
//!   runtime dependencies (no `openraft`, no `tellus`, no `honey_bees`).
//! - `--features cluster-raft`: traditional OpenRaft Multi-Raft + Placement
//!   consistency-core backend (`raft_backend`).
//! - `--features cluster-actor`: `tellus`-based Akka-style Actor sharding and
//!   clustering backend (`actor`).

pub mod traits;
pub mod types;

#[cfg(feature = "cluster-raft")]
pub mod raft_backend;

#[cfg(feature = "cluster-raft")]
pub mod raft_wire;

#[cfg(feature = "cluster-actor")]
pub mod actor;

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
pub mod sim;

pub use traits::{ClusterIngressNode, ShardRouteJudge};
pub use types::{
    ClusterBackendKind, ClusterNodeId, PlacementEpoch, RouteDecision, RouteRedirect,
    ROUTE_REDIRECT_FORMAT_VERSION,
};
