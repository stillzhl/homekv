//! Experimental, memory-only RF=3 actors. Success means the local replica
//! applied the operation. Replicas can disagree until peer delivery resumes.
//! See docs/actor-cluster.md for the supported v2 subset and repair policy.
mod peer;
mod shard;

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};

use anyhow::{ensure, Context, Result};
use async_trait::async_trait;
use serde_derive::{Deserialize, Serialize};
use tokio::net::TcpListener;
use tokio::task::JoinSet;

use crate::data_model::{DataCommand, DeleteCondition, SetCondition, TtlSpec};
use crate::data_plane::{
    CodecLimitsV2, Request, RequestPayloadV2, RequestV2, Status, TopologyNodeInfo,
    TopologyShardInfo, TopologySnapshot,
};
use crate::data_plane_runtime::{
    serve_listener_v2, HandlerResponse, HandlerResponseV2, RequestHandlerV2, RuntimeLimits,
};
use crate::routing::{RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};
use crate::storage::{shard_for_key, LOGICAL_SHARD_COUNT};
use shard::Replica;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Member {
    pub id: u64,
    pub data: SocketAddr,
    pub peer: SocketAddr,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    pub cluster_id: String,
    pub nodes: Vec<Member>,
}

pub struct ActorNode {
    local: Member,
    members: BTreeMap<u64, Member>,
    topology: TopologySnapshot,
    // A roster fingerprint detects configuration mistakes. It is not authentication.
    roster: u128,
    replicas: Vec<OnceLock<Replica>>,
    shared: BTreeMap<u64, Vec<u16>>,
}

impl ActorNode {
    pub fn new(id: u64, mut config: ClusterConfig) -> Result<Self> {
        let cluster_id = config
            .cluster_id
            .as_bytes()
            .try_into()
            .context("cluster_id must be exactly 16 bytes")?;
        let n = config.nodes.len();
        ensure!(
            (3..=usize::from(LOGICAL_SHARD_COUNT)).contains(&n),
            "expected 3 to 1024 members"
        );
        config.nodes.sort_by_key(|member| member.id);
        let mut endpoints = BTreeSet::new();
        let mut members = BTreeMap::new();
        for node in &config.nodes {
            ensure!(
                node.id != 0 && members.insert(node.id, node.clone()).is_none(),
                "member IDs must be unique and nonzero"
            );
            for addr in [node.data, node.peer] {
                ensure!(
                    addr.port() != 0 && !addr.ip().is_unspecified() && endpoints.insert(addr),
                    "expected distinct, concrete endpoints, got {addr}"
                );
            }
        }
        let local = members.get(&id).context("missing local member")?.clone();
        let roster = xxhash_rust::xxh3::xxh3_128(&bincode::serialize(&config)?);
        let nodes = config
            .nodes
            .iter()
            .map(|node| TopologyNodeInfo {
                node_id: node.id,
                data_endpoint: node.data.to_string(),
                failure_domain: String::new(),
            })
            .collect();
        let mut shared: BTreeMap<u64, Vec<u16>> = BTreeMap::new();
        let shards = (0..LOGICAL_SHARD_COUNT)
            .map(|shard_id| {
                let voters = std::array::from_fn(|offset| {
                    config.nodes[(usize::from(shard_id) + offset) % n].id
                });
                // Reuse v2's RF=3 routing slots. Any replica may serve. Prefer
                // the seed when it owns the shard, including during a partition.
                let preferred = if voters.contains(&id) {
                    for other in voters {
                        if other != id {
                            shared.entry(other).or_default().push(shard_id);
                        }
                    }
                    id
                } else {
                    voters[0]
                };
                TopologyShardInfo {
                    shard_id,
                    voters,
                    desired_leader: voters[0],
                    leader_hint: Some(preferred),
                    epoch: 1,
                }
            })
            .collect();
        Ok(Self {
            local,
            members,
            roster,
            shared,
            replicas: (0..LOGICAL_SHARD_COUNT).map(|_| OnceLock::new()).collect(),
            topology: TopologySnapshot {
                cluster_id,
                placement_epoch: 1,
                nodes,
                shards,
            },
        })
    }

    pub fn local(&self) -> &Member {
        &self.local
    }

    fn replica(&self, shard: u16) -> &Replica {
        self.replicas[usize::from(shard)].get_or_init(|| Replica::new(self.local.id))
    }

    /// Serve an SDK endpoint and a separate trusted peer endpoint. Dropping
    /// this future cancels the sender tasks and peer connections together.
    pub async fn serve(self: Arc<Self>, data: TcpListener, peer: TcpListener) -> Result<()> {
        ensure!(data.local_addr()? == self.local.data, "wrong data listener");
        let mut workers = JoinSet::new();
        for &id in self.shared.keys() {
            let node = self.clone();
            workers.spawn(async move { node.replicate(id).await });
        }
        tokio::select! {
            result = serve_listener_v2(data, self.clone(), CodecLimitsV2::default(), RuntimeLimits::default()) => result?,
            result = self.serve_peers(peer) => result?,
            result = workers.join_next() => anyhow::bail!("replication worker stopped: {result:?}"),
        }
        Ok(())
    }
}

fn supported(op: &DataCommand) -> bool {
    matches!(
        op,
        DataCommand::Get { .. }
            | DataCommand::Exists { .. }
            | DataCommand::StrLen { .. }
            | DataCommand::Set {
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear | TtlSpec::Keep,
                return_prev: false,
                ..
            }
            | DataCommand::Del {
                condition: DeleteCondition::Always,
                return_prev: false,
                ..
            }
    )
}

#[async_trait]
impl RequestHandlerV2 for ActorNode {
    async fn handle_v1(&self, _: Request) -> HandlerResponse {
        HandlerResponse::new(Status::UnsupportedVersion, vec![])
    }

    async fn handle_v2(&self, request: RequestV2) -> HandlerResponseV2 {
        let op = match request.payload {
            RequestPayloadV2::TopologyQuery { min_epoch } => {
                return if request.shard_id != 0 || request.token.is_some() {
                    HandlerResponseV2::empty(Status::MalformedRequest)
                } else if min_epoch.is_some_and(|epoch| epoch > self.topology.placement_epoch) {
                    HandlerResponseV2::empty(Status::ClosedOrUnavailable)
                } else {
                    HandlerResponseV2::ok_topology(self.topology.clone())
                };
            }
            RequestPayloadV2::Data(op) => op,
        };
        let shard = shard_for_key(op.key()).as_u16();
        if shard != request.shard_id {
            return HandlerResponseV2::empty(Status::WrongShard);
        }
        let route = &self.topology.shards[usize::from(shard)];
        if !route.voters.contains(&self.local.id) {
            return HandlerResponseV2::redirect(RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: route.epoch,
                leader_hint: Some(route.desired_leader),
                endpoint_hint: Some(self.members[&route.desired_leader].data.to_string()),
            });
        }
        if request.token.is_some()
            || !supported(&op)
            || matches!(&op, DataCommand::Set { value, .. } if value.len() > CodecLimitsV2::default().base.max_value)
        {
            return HandlerResponseV2::empty(Status::MalformedRequest);
        }
        self.replica(shard).execute(op).await
    }
}
