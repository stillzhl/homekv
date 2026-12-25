//! Core cluster-neutral identity, routing, and backend-selection types.
//!
//! When `cluster-raft` is enabled, `PlacementEpoch`, `RouteRedirect`,
//! `RouteDecision`, and `ROUTE_REDIRECT_FORMAT_VERSION` are re-exported
//! directly from `crate::routing` / `crate::placement` so existing Raft and
//! M4/M9 code share the exact same Rust types with zero edits to the
//! `symbolics`-verified modules. When `cluster-raft` is disabled, identical
//! standalone definitions are provided with zero `openraft` dependency.

use std::fmt;

#[cfg(feature = "cluster-raft")]
pub type ClusterNodeId = crate::raft::RaftNodeId;

#[cfg(not(feature = "cluster-raft"))]
pub type ClusterNodeId = u64;

#[cfg(feature = "cluster-raft")]
pub use crate::placement::PlacementEpoch;

#[cfg(not(feature = "cluster-raft"))]
pub type PlacementEpoch = u64;

#[cfg(feature = "cluster-raft")]
pub use crate::routing::{RouteDecision, RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};

#[cfg(not(feature = "cluster-raft"))]
mod standalone_routing {
    use serde_derive::{Deserialize, Serialize};

    use super::{ClusterNodeId, PlacementEpoch};

    /// Format version of the [`RouteRedirect`] body encoding.
    pub const ROUTE_REDIRECT_FORMAT_VERSION: u16 = 1;

    /// Advisory routing hint carried in a `StaleRouteOrNotOwner` response body.
    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
    pub struct RouteRedirect {
        pub format_version: u16,
        /// Best known placement epoch.
        pub route_epoch: PlacementEpoch,
        /// Advisory leader / primary owner for the shard, if known.
        pub leader_hint: Option<ClusterNodeId>,
        /// Advisory endpoint for the hinted leader / primary, if known.
        pub endpoint_hint: Option<String>,
    }

    impl RouteRedirect {
        pub fn encode(&self) -> Vec<u8> {
            bincode::serialize(self).expect("RouteRedirect must stay bincode-serializable")
        }

        /// Decode a redirect body. Returns `None` for foreign format versions
        /// or malformed input; callers treat that as "no usable hint".
        pub fn decode(bytes: &[u8]) -> Option<Self> {
            let decoded: Self = bincode::deserialize(bytes).ok()?;
            if decoded.format_version == ROUTE_REDIRECT_FORMAT_VERSION {
                Some(decoded)
            } else {
                None
            }
        }
    }

    /// Routing decision for one request.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub enum RouteDecision {
        /// This node owns the shard locally: serve locally.
        Local { route_epoch: PlacementEpoch },
        /// This node does not own the shard: redirect and never serve locally.
        Redirect(RouteRedirect),
        /// No placement is known yet: the node cannot route.
        Unavailable,
    }
}

#[cfg(not(feature = "cluster-raft"))]
pub use standalone_routing::{RouteDecision, RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};

/// Identifies which execution / distribution backend backs a HomeKV node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClusterBackendKind {
    /// Isolated single-node shard-owned engine (no cross-node coordination).
    SingleNode,
    /// Traditional OpenRaft Multi-Raft + Placement consistency-core backend.
    #[cfg(feature = "cluster-raft")]
    Raft,
    /// Akka-style Actor model distributed backend powered by `tellus`.
    #[cfg(feature = "cluster-actor")]
    Actor,
}

impl ClusterBackendKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SingleNode => "single-node",
            #[cfg(feature = "cluster-raft")]
            Self::Raft => "raft",
            #[cfg(feature = "cluster-actor")]
            Self::Actor => "actor",
        }
    }

    /// Returns the backends compiled into this build via Cargo feature flags.
    pub const fn compiled_backends() -> &'static [Self] {
        &[
            Self::SingleNode,
            #[cfg(feature = "cluster-raft")]
            Self::Raft,
            #[cfg(feature = "cluster-actor")]
            Self::Actor,
        ]
    }
}

impl fmt::Display for ClusterBackendKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
