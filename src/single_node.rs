//! Isolated single-node HomeKV runtime.
//!
//! Compiles with zero distributed dependencies (`cargo build --no-default-features`)
//! and exposes the shared-nothing [`ShardStore`], Data Plane v1+v2 serving,
//! single-node [`TopologySnapshot`] synthesis for [`HomeKvClient`](crate::client::HomeKvClient),
//! and [`ClusterIngressNode`] integration.

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use crate::cluster::traits::ClusterIngressNode;
use crate::cluster::types::ClusterBackendKind;
use crate::data_model::{
    Clock, DataCommand, DataError, DataResponse, IdempotencyToken, SystemClock,
};
use crate::data_plane::{CodecLimitsV2, TopologyNodeInfo, TopologyShardInfo, TopologySnapshot};
use crate::data_plane_adapter::ShardRequestHandler;
use crate::data_plane_runtime::{
    serve_listener_v2_with_metrics, DataPlaneV2Metrics, RequestHandlerV2, RuntimeError,
    RuntimeLimits,
};
use crate::storage::{
    ShardEngineError, ShardStore, ShardStoreMetrics, DEFAULT_SHARD_QUEUE_CAPACITY,
    LOGICAL_SHARD_COUNT,
};

/// Configuration for a standalone single-node HomeKV instance.
#[derive(Clone)]
pub struct SingleNodeConfig {
    /// 16-byte cluster identity surfaced in `TopologySnapshot`.
    pub cluster_id: [u8; 16],
    /// Advertised data-plane endpoint for `TopologyQuery` responses.
    pub data_endpoint: String,
    /// Bounded per-shard worker queue capacity.
    pub queue_capacity: usize,
    /// Injectable clock (defaults to [`SystemClock`]; use `SimClock` in DST).
    pub clock: Arc<dyn Clock>,
}

impl Default for SingleNodeConfig {
    fn default() -> Self {
        Self {
            cluster_id: *b"homekv-single001",
            data_endpoint: "127.0.0.1:20003".to_string(),
            queue_capacity: DEFAULT_SHARD_QUEUE_CAPACITY,
            clock: Arc::new(SystemClock),
        }
    }
}

/// Running TCP Data Plane v1+v2 handle attached to a [`SingleNodeEngine`].
pub struct SingleNodeDataPlaneHandle {
    local_addr: SocketAddr,
    handler: Arc<ShardRequestHandler>,
    metrics: Arc<DataPlaneV2Metrics>,
    task: Option<JoinHandle<Result<(), RuntimeError>>>,
}

impl SingleNodeDataPlaneHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn endpoint(&self) -> String {
        self.local_addr.to_string()
    }

    pub fn handler(&self) -> &Arc<ShardRequestHandler> {
        &self.handler
    }

    pub fn metrics(&self) -> &Arc<DataPlaneV2Metrics> {
        &self.metrics
    }

    pub async fn shutdown(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

/// Single-node shard-owned HomeKV engine with zero cluster dependencies.
#[derive(Clone)]
pub struct SingleNodeEngine {
    store: ShardStore,
    clock: Arc<dyn Clock>,
    topology: TopologySnapshot,
    handler: Arc<ShardRequestHandler>,
}

impl SingleNodeEngine {
    pub fn start(config: SingleNodeConfig) -> Self {
        let store = ShardStore::spawn_with_clock(config.queue_capacity, config.clock.clone());
        let topology = single_node_topology(config.cluster_id, config.data_endpoint);
        let handler = Arc::new(
            ShardRequestHandler::local(store.clone())
                .with_clock(config.clock.clone())
                .with_topology(topology.clone()),
        );
        Self {
            store,
            clock: config.clock,
            topology,
            handler,
        }
    }

    pub fn start_default() -> Self {
        Self::start(SingleNodeConfig::default())
    }

    pub fn from_store(store: ShardStore, config: SingleNodeConfig) -> Self {
        let topology = single_node_topology(config.cluster_id, config.data_endpoint);
        let handler = Arc::new(
            ShardRequestHandler::local(store.clone())
                .with_clock(config.clock.clone())
                .with_topology(topology.clone()),
        );
        Self {
            store,
            clock: config.clock,
            topology,
            handler,
        }
    }

    pub fn store(&self) -> &ShardStore {
        &self.store
    }

    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    pub fn handler(&self) -> &Arc<ShardRequestHandler> {
        &self.handler
    }

    pub fn topology(&self) -> &TopologySnapshot {
        &self.topology
    }

    pub async fn execute_local(
        &self,
        token: Option<IdempotencyToken>,
        op: DataCommand,
    ) -> Result<Result<DataResponse, DataError>, ShardEngineError> {
        let now_ms = self.clock.now_ms();
        self.store.try_execute_at(now_ms, token, op).await
    }

    pub async fn metrics(&self) -> Result<ShardStoreMetrics, ShardEngineError> {
        self.store.metrics().await
    }

    pub fn serve_data_plane_v2_listener(
        &self,
        listener: TcpListener,
        codec_limits: CodecLimitsV2,
        runtime_limits: RuntimeLimits,
    ) -> Result<SingleNodeDataPlaneHandle, RuntimeError> {
        let runtime_limits = runtime_limits.validate()?;
        let local_addr = listener.local_addr()?;
        let endpoint = local_addr.to_string();
        let topology = single_node_topology(self.topology.cluster_id, endpoint);
        let handler = Arc::new(
            ShardRequestHandler::local(self.store.clone())
                .with_clock(self.clock.clone())
                .with_topology(topology),
        );
        let metrics = Arc::new(DataPlaneV2Metrics::default());
        let task = tokio::spawn(serve_listener_v2_with_metrics(
            listener,
            handler.clone(),
            codec_limits,
            runtime_limits,
            metrics.clone(),
        ));
        Ok(SingleNodeDataPlaneHandle {
            local_addr,
            handler,
            metrics,
            task: Some(task),
        })
    }

    pub async fn start_data_plane_v2(
        &self,
        bind_addr: &str,
        codec_limits: CodecLimitsV2,
        runtime_limits: RuntimeLimits,
    ) -> Result<SingleNodeDataPlaneHandle, RuntimeError> {
        let listener = TcpListener::bind(bind_addr).await?;
        self.serve_data_plane_v2_listener(listener, codec_limits, runtime_limits)
    }

    pub async fn shutdown(&self) -> Result<(), ShardEngineError> {
        self.store.shutdown().await
    }
}

#[async_trait]
impl ClusterIngressNode for SingleNodeEngine {
    fn backend_kind(&self) -> ClusterBackendKind {
        ClusterBackendKind::SingleNode
    }

    fn data_plane_handler(&self) -> Arc<dyn RequestHandlerV2> {
        self.handler.clone()
    }

    async fn topology_snapshot(&self, _min_epoch: Option<u64>) -> Option<TopologySnapshot> {
        Some(self.topology.clone())
    }

    async fn shutdown(&self) -> Result<(), String> {
        self.store.shutdown().await.map_err(|e| e.to_string())
    }
}

/// Build a canonical single-node [`TopologySnapshot`] owning all logical shards.
pub fn single_node_topology(cluster_id: [u8; 16], data_endpoint: String) -> TopologySnapshot {
    let shards = (0..LOGICAL_SHARD_COUNT)
        .map(|shard_id| TopologyShardInfo {
            shard_id,
            voters: [1, 0, 0],
            desired_leader: 1,
            leader_hint: Some(1),
            epoch: 1,
        })
        .collect();
    TopologySnapshot {
        cluster_id,
        placement_epoch: 1,
        nodes: vec![TopologyNodeInfo {
            node_id: 1,
            data_endpoint,
            failure_domain: "local".to_string(),
        }],
        shards,
    }
}
