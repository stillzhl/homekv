//! Feature-isolation and single-node E2E verification.
//!
//! This test target has no `required-features`, so it runs under
//! `--no-default-features`, `--features cluster-actor`, `--features cluster-raft`,
//! and default features.

use std::sync::Arc;

use homekv::client::{ClientConfig, HomeKvClient, Json};
use homekv::cluster::{ClusterBackendKind, ClusterIngressNode};
use homekv::data_model::{DataCommand, DataResponse, IdempotencyToken, SimClock};
use homekv::data_plane::{CodecLimitsV2, RequestPayloadV2, RequestV2, Status};
use homekv::data_plane_runtime::{RequestHandlerV2, RuntimeLimits};
use homekv::single_node::{SingleNodeConfig, SingleNodeEngine};
use homekv::storage::{shard_for_key, LOGICAL_SHARD_COUNT};
use serde_derive::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Profile {
    name: String,
    level: u32,
}

#[test]
fn compiled_backends_match_active_cargo_features() {
    let backends = ClusterBackendKind::compiled_backends();
    assert!(backends.contains(&ClusterBackendKind::SingleNode));

    #[cfg(feature = "cluster-raft")]
    assert!(backends.contains(&ClusterBackendKind::Raft));
    #[cfg(not(feature = "cluster-raft"))]
    assert!(!backends.iter().any(|b| b.as_str() == "raft"));

    #[cfg(feature = "cluster-actor")]
    assert!(backends.contains(&ClusterBackendKind::Actor));
    #[cfg(not(feature = "cluster-actor"))]
    assert!(!backends.iter().any(|b| b.as_str() == "actor"));
}

#[tokio::test]
async fn single_node_engine_serves_v2_client_all_types_cas_ttl_dedup_and_topology() {
    let clock = Arc::new(SimClock::new(10_000));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = listener.local_addr().unwrap().to_string();

    let engine = SingleNodeEngine::start(SingleNodeConfig {
        cluster_id: *b"homekv-iso-00001",
        data_endpoint: endpoint.clone(),
        clock: clock.clone(),
        ..SingleNodeConfig::default()
    });
    assert_eq!(engine.backend_kind(), ClusterBackendKind::SingleNode);

    let handle = engine
        .serve_data_plane_v2_listener(listener, CodecLimitsV2::default(), RuntimeLimits::default())
        .unwrap();

    // Direct WrongShard rejection on raw RequestV2 before execution.
    let wrong_key = b"wrong-shard-check".to_vec();
    let wrong_shard = (shard_for_key(&wrong_key).as_u16() + 1) % LOGICAL_SHARD_COUNT;
    let wrong_resp = handle
        .handler()
        .handle_v2(RequestV2 {
            request_id: 1,
            shard_id: wrong_shard,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key: wrong_key }),
        })
        .await;
    assert_eq!(wrong_resp.status, Status::WrongShard);

    let client = HomeKvClient::connect(ClientConfig::new(vec![endpoint.clone()]))
        .await
        .unwrap();

    // Cold-start TopologyQuery returns single node owning all 1024 logical shards.
    let topo = client.refresh_topology(None).await.unwrap();
    assert_eq!(topo.placement_epoch, 1);
    assert_eq!(topo.nodes.len(), 1);
    assert_eq!(topo.nodes[0].node_id, 1);
    assert_eq!(topo.nodes[0].data_endpoint, endpoint);
    assert_eq!(topo.shards.len(), LOGICAL_SHARD_COUNT as usize);

    // 1. Bytes + CAS (.nx / .if_version)
    let first = client.set("k:bytes", "v1").nx().send().await.unwrap();
    assert!(first.applied);
    assert_eq!(first.version, 1);
    let skipped = client.set("k:bytes", "v2").nx().send().await.unwrap();
    assert!(!skipped.applied);
    let updated = client
        .set("k:bytes", "v2")
        .if_version(1)
        .return_prev()
        .send()
        .await
        .unwrap();
    assert!(updated.applied);
    assert_eq!(updated.version, 2);
    assert_eq!(
        client.get::<String>("k:bytes").await.unwrap(),
        Some("v2".to_string())
    );

    // Typed JSON payload
    let profile = Profile {
        name: "ada".into(),
        level: 9,
    };
    client
        .set("k:json", Json(profile.clone()))
        .send()
        .await
        .unwrap();
    let got_profile: Option<Json<Profile>> = client.get("k:json").await.unwrap();
    assert_eq!(got_profile.map(Json::into_inner), Some(profile));

    // 2. Counter + IdempotencyToken deduplication
    let tok = IdempotencyToken {
        client_id: 77,
        seq_no: 1,
    };
    let r1 = client
        .execute_command_with_token(
            DataCommand::IncrBy {
                key: b"k:ctr".to_vec(),
                delta: 5,
            },
            Some(tok),
        )
        .await
        .unwrap();
    let r2 = client
        .execute_command_with_token(
            DataCommand::IncrBy {
                key: b"k:ctr".to_vec(),
                delta: 5,
            },
            Some(tok),
        )
        .await
        .unwrap();
    assert_eq!(r1, DataResponse::Int(5));
    assert_eq!(r2, DataResponse::Int(5));
    assert_eq!(client.counter("k:ctr").incr_by(3).await.unwrap(), 8);

    // 3. Hash
    let hash = client.hash("k:hash");
    assert_eq!(hash.set("field", "val").await.unwrap(), 1);
    assert_eq!(
        hash.get::<String>("field").await.unwrap(),
        Some("val".into())
    );
    assert_eq!(hash.incr_by("hits", 4).await.unwrap(), 4);

    // 4. List
    let list = client.list("k:list");
    assert_eq!(list.rpush(["a", "b"]).await.unwrap(), 2);
    assert_eq!(list.lpop_one::<String>().await.unwrap(), Some("a".into()));
    assert_eq!(list.len().await.unwrap(), 1);

    // 5. Set
    let set = client.set_of("k:set");
    assert_eq!(set.add(["x", "y"]).await.unwrap(), 2);
    assert!(set.is_member("x").await.unwrap());
    assert_eq!(set.len().await.unwrap(), 2);

    // 6. Sorted Set
    let zset = client.zset("k:zset");
    assert_eq!(zset.add([(1.5, "m1")]).await.unwrap(), 1);
    assert_eq!(zset.add([(3.5, "m2")]).await.unwrap(), 1);
    assert_eq!(zset.score("m2").await.unwrap(), Some(3.5));
    assert_eq!(zset.rank("m1").await.unwrap(), Some(0));

    // Deterministic SimClock TTL expiry
    client
        .set("k:ttl", "ephemeral")
        .ttl_ms(250)
        .send()
        .await
        .unwrap();
    assert_eq!(
        client.get::<String>("k:ttl").await.unwrap(),
        Some("ephemeral".into())
    );
    clock.set_ms(10_300);
    assert_eq!(client.get::<String>("k:ttl").await.unwrap(), None);

    handle.shutdown().await;
    engine.shutdown().await.unwrap();
}
