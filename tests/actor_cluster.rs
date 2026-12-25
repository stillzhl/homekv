//! Integration tests for the multi-AZ / multi-region `tellus` Actor cluster mode
//! (HLC LWW and epoch-fenced primary + Bodega Roster Lease linearizable modes).
//!
//! Zero `openraft` imports: compiles and passes under both
//! `--no-default-features --features cluster-actor` and default features.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use homekv::client::{ClientConfig, HomeKvClient};
use homekv::cluster::actor::{
    shard_persistence_id, ActorClusterMesh, ActorClusterMetricsSnapshot, ActorClusterNode,
    ActorMemberInfo, ActorNodeConfig, ActorNodeError, ActorPersistenceConfig,
    ActorQuicRemotingConfig, ActorRoutingPolicy, ActorWalConfig, ActorWalStore, ClusterWireMessage,
    ReadConsistency, ReplicaEntryReadWire, ReplicaSpreadPolicy, ReplicaStamp, ReplicationConfig,
    ShardPlacementTable, TopologyLocation, WriteConsistency,
};
use homekv::cluster::ClusterNodeId;
use homekv::data_model::{
    DataCommand, DataError, DataResponse, DataValue, DeleteCondition, EntryRecord,
    IdempotencyToken, SetCondition, TtlSpec,
};
use homekv::data_plane::{
    decode_response_v2, encode_response_v2, CodecLimitsV2, RequestPayloadV2, RequestV2,
    ResponsePayloadV2, ResponseV2, Status, VERSION_V2,
};
use homekv::data_plane_runtime::{RequestHandlerV2, RuntimeLimits};
use homekv::storage::{shard_for_key, LOGICAL_SHARD_COUNT};
use tokio::net::TcpListener;

fn member(node_id: ClusterNodeId, region: &str, zone: &str) -> ActorMemberInfo {
    ActorMemberInfo {
        node_id,
        data_endpoint: format!("127.0.0.1:{}", 22000 + node_id),
        actor_endpoint: None,
        location: TopologyLocation::new(region, zone),
    }
}

fn find_key_where<F>(placement: &ShardPlacementTable, tag: &str, pred: F) -> Vec<u8>
where
    F: Fn(u16, &[ClusterNodeId]) -> bool,
{
    for i in 0..100_000u32 {
        let key = format!("{tag}-{i}").into_bytes();
        let shard = shard_for_key(&key).as_u16();
        if pred(shard, placement.replicas_for(shard)) {
            return key;
        }
    }
    panic!("no matching key found for {tag}");
}

async fn start_actor_with_tcp(
    mut cfg: ActorNodeConfig,
) -> (
    Arc<ActorClusterNode>,
    homekv::cluster::actor::ActorDataPlaneServerHandle,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    cfg.data_endpoint = listener.local_addr().unwrap().to_string();
    let node = Arc::new(ActorClusterNode::start(cfg).await.unwrap());
    let handle = node
        .serve_data_plane_v2_listener(listener, CodecLimitsV2::default(), RuntimeLimits::default())
        .unwrap();
    (node, handle)
}

#[test]
fn multi_region_and_multi_az_spread_placement_and_locality_hints() {
    let cluster_id = *b"homekv-mr-maz-01";
    let members_2r3az = BTreeMap::from([
        (1, member(1, "us-east-1", "us-east-1a")),
        (2, member(2, "us-east-1", "us-east-1b")),
        (3, member(3, "us-east-1", "us-east-1c")),
        (4, member(4, "eu-west-1", "eu-west-1a")),
        (5, member(5, "eu-west-1", "eu-west-1b")),
        (6, member(6, "eu-west-1", "eu-west-1c")),
    ]);

    // RF=2 across 2 cloud regions: every shard MUST span both us-east-1 and eu-west-1.
    let p_rf2 = ShardPlacementTable::compute(
        cluster_id,
        1,
        2,
        ReplicaSpreadPolicy::RegionAndZoneSpread,
        members_2r3az.clone(),
    );
    for shard_id in 0..LOGICAL_SHARD_COUNT {
        let replicas = p_rf2.replicas_for(shard_id);
        assert_eq!(replicas.len(), 2);
        let regions: BTreeSet<_> = replicas
            .iter()
            .map(|id| p_rf2.member(*id).unwrap().location.cloud_region.as_str())
            .collect();
        assert_eq!(regions.len(), 2, "shard {shard_id} did not span 2 regions");
    }

    // Locality-ordered TopologySnapshot from eu-west-1 always hints an eu-west-1 replica,
    // and from us-east-1 always hints a us-east-1 replica.
    let eu_loc = TopologyLocation::new("eu-west-1", "eu-west-1a");
    let us_loc = TopologyLocation::new("us-east-1", "us-east-1a");
    let eu_snap = p_rf2.to_topology_snapshot_for(4, &eu_loc);
    let us_snap = p_rf2.to_topology_snapshot_for(1, &us_loc);
    for shard_id in 0..LOGICAL_SHARD_COUNT as usize {
        let eu_hint = eu_snap.shards[shard_id].leader_hint.unwrap();
        let us_hint = us_snap.shards[shard_id].leader_hint.unwrap();
        assert_eq!(
            p_rf2.member(eu_hint).unwrap().location.cloud_region,
            "eu-west-1"
        );
        assert_eq!(
            p_rf2.member(us_hint).unwrap().location.cloud_region,
            "us-east-1"
        );
    }

    // Round-trip TopologySnapshot through Compact Data Plane v2 wire codec.
    let wire = ResponseV2 {
        request_id: 7,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(eu_snap.clone()),
    };
    let limits = CodecLimitsV2::default();
    let encoded = encode_response_v2(&wire, limits).unwrap();
    let decoded = decode_response_v2(&encoded, limits).unwrap();
    assert_eq!(decoded, wire);
    assert_eq!(encoded[2], VERSION_V2);

    // RF=3 across 3 AZs in 1 region: every shard MUST span all 3 AZs.
    let members_1r3az = BTreeMap::from([
        (1, member(1, "us-east-1", "us-east-1a")),
        (2, member(2, "us-east-1", "us-east-1a")),
        (3, member(3, "us-east-1", "us-east-1b")),
        (4, member(4, "us-east-1", "us-east-1b")),
        (5, member(5, "us-east-1", "us-east-1c")),
        (6, member(6, "us-east-1", "us-east-1c")),
    ]);
    let p_rf3 = ShardPlacementTable::compute(
        cluster_id,
        1,
        3,
        ReplicaSpreadPolicy::RegionAndZoneSpread,
        members_1r3az,
    );
    for shard_id in 0..LOGICAL_SHARD_COUNT {
        let replicas = p_rf3.replicas_for(shard_id);
        let zones: BTreeSet<_> = replicas
            .iter()
            .map(|id| {
                p_rf3
                    .member(*id)
                    .unwrap()
                    .location
                    .availability_zone
                    .as_str()
            })
            .collect();
        assert_eq!(zones.len(), 3, "shard {shard_id} did not span 3 AZs");
    }
}

#[tokio::test]
async fn leaderless_symmetric_peers_coordinate_locally_with_zero_forwards() {
    let cluster_id = *b"homekv-sym-rf3-1";
    let zones = ["us-east-1a", "us-east-1b", "us-east-1c"];
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (idx, zone) in zones.iter().enumerate() {
        let cfg = ActorNodeConfig {
            node_id: (idx + 1) as u64,
            cluster_id,
            location: TopologyLocation::new("us-east-1", *zone),
            replication: ReplicationConfig {
                replication_factor: 3,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::Quorum {
                    timeout: Duration::from_secs(2),
                },
                read_consistency: ReadConsistency::LocalOne,
            },
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            ..ActorNodeConfig::default()
        };
        let (node, handle) = start_actor_with_tcp(cfg).await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    // Write directly to EVERY node symmetrically (no leader!).
    for (i, node) in nodes.iter().enumerate() {
        node.execute(
            None,
            DataCommand::Set {
                key: format!("sym-key-{i}").into_bytes(),
                value: format!("sym-val-{i}").into_bytes(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();
    }
    for node in &nodes {
        assert_eq!(node.metrics().locality_forwards_total, 0);
        assert!(node.metrics().coordinated_writes_total >= 1);
    }

    // Exercise all 6 data structures + CAS + TTL through HomeKvClient.
    let client = HomeKvClient::connect(ClientConfig::new(vec![handles[0].endpoint()]))
        .await
        .unwrap();
    let topo = client.refresh_topology(None).await.unwrap();
    assert_eq!(topo.nodes.len(), 3);
    assert_eq!(topo.nodes[0].failure_domain, "us-east-1/us-east-1a");

    assert!(
        client
            .set("t:bytes", "v1")
            .nx()
            .send()
            .await
            .unwrap()
            .applied
    );
    assert_eq!(client.counter("t:ctr").incr_by(7).await.unwrap(), 7);
    assert_eq!(client.hash("t:hash").set("f", "v").await.unwrap(), 1);
    assert_eq!(
        client.hash("t:hash").get::<String>("f").await.unwrap(),
        Some("v".into())
    );
    assert_eq!(client.list("t:list").rpush(["p", "q"]).await.unwrap(), 2);
    assert_eq!(
        client.list("t:list").lpop_one::<String>().await.unwrap(),
        Some("p".into())
    );
    assert_eq!(client.set_of("t:set").add(["a", "b"]).await.unwrap(), 2);
    assert!(client.set_of("t:set").is_member("b").await.unwrap());
    assert_eq!(client.zset("t:zset").add([(4.2, "z")]).await.unwrap(), 1);
    assert_eq!(client.zset("t:zset").score("z").await.unwrap(), Some(4.2));
    client
        .set("t:ttl", "temp")
        .ttl_ms(60_000)
        .send()
        .await
        .unwrap();
    assert_eq!(
        client.get::<String>("t:ttl").await.unwrap(),
        Some("temp".into())
    );

    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn multi_region_local_quorum_commits_locally_and_replicates_async_to_remote_region() {
    let cluster_id = *b"homekv-locq-mr01";
    let locs = [
        (1u64, "us-east-1", "us-east-1a"),
        (2u64, "us-east-1", "us-east-1b"),
        (3u64, "eu-west-1", "eu-west-1a"),
    ];
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (id, region, zone) in locs {
        let cfg = ActorNodeConfig {
            node_id: id,
            cluster_id,
            location: TopologyLocation::new(region, zone),
            replication: ReplicationConfig {
                replication_factor: 3,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::LocalQuorum {
                    timeout: Duration::from_secs(2),
                },
                read_consistency: ReadConsistency::LocalOne,
            },
            ..ActorNodeConfig::default()
        };
        let (node, handle) = start_actor_with_tcp(cfg).await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    // Write 20 keys coordinated from us-east-1a (commits on us-east-1 majority {1, 2},
    // streams async fire-and-forget to eu-west-1a).
    for i in 0..20u32 {
        nodes[0]
            .execute(
                None,
                DataCommand::Set {
                    key: format!("mr-lq-{i}").into_bytes(),
                    value: format!("v-{i}").into_bytes(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(nodes[0].metrics().quorum_writes_completed, 20);

    // Poll until async remote replication arrives at eu-west-1a.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let mut all_present = true;
        for i in 0..20u32 {
            let res = nodes[2]
                .execute(
                    None,
                    DataCommand::Get {
                        key: format!("mr-lq-{i}").into_bytes(),
                    },
                )
                .await
                .unwrap()
                .unwrap();
            if res != DataResponse::OptBytes(Some(format!("v-{i}").into_bytes())) {
                all_present = false;
                break;
            }
        }
        if all_present {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "eu-west-1a did not receive async LocalQuorum writes"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn lww_out_of_order_convergence_tombstones_and_automatic_read_repair() {
    let cluster_id = *b"homekv-lww-rr-01";
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (id, zone) in [(1u64, "a"), (2u64, "b"), (3u64, "c")] {
        let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
            node_id: id,
            cluster_id,
            location: TopologyLocation::new("us-west-2", zone),
            replication: ReplicationConfig {
                replication_factor: 3,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::Quorum {
                    timeout: Duration::from_secs(2),
                },
                read_consistency: ReadConsistency::Quorum {
                    timeout: Duration::from_secs(2),
                },
            },
            ..ActorNodeConfig::default()
        })
        .await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    // 1. Out-of-order LWW entry sync: apply newer stamp BEFORE older stamp on node 1.
    let key = b"lww-order-key".to_vec();
    let shard_id = shard_for_key(&key).as_u16();
    let old_stamp = ReplicaStamp {
        hlc_ts_ms: 1_000,
        origin_node_id: 1,
        origin_seq: 1,
    };
    let new_stamp = ReplicaStamp {
        hlc_ts_ms: 2_000,
        origin_node_id: 2,
        origin_seq: 1,
    };
    let del_stamp = ReplicaStamp {
        hlc_ts_ms: 3_000,
        origin_node_id: 3,
        origin_seq: 1,
    };

    let make_rec = |v: &[u8], ver: u64| {
        Some(EntryRecord {
            value: DataValue::Bytes(v.to_vec()),
            version: ver,
            expires_at_ms: None,
        })
    };

    nodes[0]
        .node_ref()
        .tell(ClusterWireMessage::ReplicateEntry {
            shard_id,
            epoch: 10,
            stamp: new_stamp,
            key: key.clone(),
            record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"newer", 2)),
            ack_to: None,
        });
    nodes[0]
        .node_ref()
        .tell(ClusterWireMessage::ReplicateEntry {
            shard_id,
            epoch: 10,
            stamp: old_stamp,
            key: key.clone(),
            record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"older", 1)),
            ack_to: None,
        });
    // Also inject newer value on node 2 only, leaving node 3 lagging behind!
    nodes[1]
        .node_ref()
        .tell(ClusterWireMessage::ReplicateEntry {
            shard_id,
            epoch: 10,
            stamp: new_stamp,
            key: key.clone(),
            record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"newer", 2)),
            ack_to: None,
        });

    // Wait briefly for fire-and-forget tells to land on node 1 and node 2.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(nodes[0].metrics().replica_stale_syncs_ignored_total >= 1);

    // Quorum read coordinated on node 3 (which is lagging / missing the key!)
    // must return "newer" AND trigger automatic read repair to node 3.
    let res = nodes[2]
        .execute(None, DataCommand::Get { key: key.clone() })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res, DataResponse::OptBytes(Some(b"newer".to_vec())));

    // Now simulate stale write vs newer delete tombstone across nodes 1 & 2.
    nodes[0]
        .node_ref()
        .tell(ClusterWireMessage::ReplicateEntry {
            shard_id,
            epoch: 10,
            stamp: del_stamp,
            key: key.clone(),
            record_bincode: ReplicaEntryReadWire::encode_record(&None),
            ack_to: None,
        });
    nodes[1]
        .node_ref()
        .tell(ClusterWireMessage::ReplicateEntry {
            shard_id,
            epoch: 10,
            stamp: del_stamp,
            key: key.clone(),
            record_bincode: ReplicaEntryReadWire::encode_record(&None),
            ack_to: None,
        });
    // Re-send older write to node 1 -> tombstone prevents resurrection.
    nodes[0]
        .node_ref()
        .tell(ClusterWireMessage::ReplicateEntry {
            shard_id,
            epoch: 10,
            stamp: new_stamp,
            key: key.clone(),
            record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"zombie", 99)),
            ack_to: None,
        });
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Quorum read from node 3 repairs node 3 to tombstone (None) and never resurrects.
    let after_del = nodes[2]
        .execute(None, DataCommand::Get { key: key.clone() })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_del, DataResponse::OptBytes(None));
    assert!(nodes[2].metrics().quorum_reads_completed >= 2);

    // Force a lagging sibling read repair: seed a newer key on node 1 only,
    // then issue a Quorum read from node 1 so at least one sibling responds
    // stale (stamp = None) and receives an automatic async read repair.
    let rr_key = b"rr-heal-key".to_vec();
    let rr_shard = shard_for_key(&rr_key).as_u16();
    let rr_stamp = ReplicaStamp {
        hlc_ts_ms: 9_000,
        origin_node_id: 1,
        origin_seq: 9,
    };
    nodes[0]
        .node_ref()
        .tell(ClusterWireMessage::ReplicateEntry {
            shard_id: rr_shard,
            epoch: 10,
            stamp: rr_stamp,
            key: rr_key.clone(),
            record_bincode: ReplicaEntryReadWire::encode_record(&make_rec(b"healed", 1)),
            ack_to: None,
        });
    tokio::time::sleep(Duration::from_millis(40)).await;
    let sibling_syncs_before = nodes[1].metrics().replica_syncs_applied_total
        + nodes[2].metrics().replica_syncs_applied_total;
    let rr_val = nodes[0]
        .execute(
            None,
            DataCommand::Get {
                key: rr_key.clone(),
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rr_val, DataResponse::OptBytes(Some(b"healed".to_vec())));
    assert!(
        nodes[0].metrics().read_repairs_sent_total >= 1,
        "expected automatic read repair on stale sibling, got {}",
        nodes[0].metrics().read_repairs_sent_total
    );
    let repair_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while nodes[1].metrics().replica_syncs_applied_total
        + nodes[2].metrics().replica_syncs_applied_total
        <= sibling_syncs_before
        && tokio::time::Instant::now() < repair_deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        nodes[1].metrics().replica_syncs_applied_total
            + nodes[2].metrics().replica_syncs_applied_total
            > sibling_syncs_before,
        "expected repaired sibling to apply automatic read repair sync"
    );

    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn non_replica_gateway_forwards_to_same_region_replica_or_redirects() {
    let cluster_id = *b"homekv-gw-loc-01";
    let locs = [
        (1u64, "us-east-1", "us-east-1a"),
        (2u64, "us-east-1", "us-east-1b"),
        (3u64, "eu-west-1", "eu-west-1a"),
        (4u64, "eu-west-1", "eu-west-1b"),
    ];

    // 1. TransparentForward picks same-region replica (never remote region!).
    let mut fwd_nodes = Vec::new();
    let mut fwd_handles = Vec::new();
    for (id, region, zone) in locs {
        let (n, h) = start_actor_with_tcp(ActorNodeConfig {
            node_id: id,
            cluster_id,
            location: TopologyLocation::new(region, zone),
            replication: ReplicationConfig {
                replication_factor: 2,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::One,
                read_consistency: ReadConsistency::LocalOne,
            },
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            ..ActorNodeConfig::default()
        })
        .await;
        fwd_nodes.push(n);
        fwd_handles.push(h);
    }
    ActorClusterMesh::form(&fwd_nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let placement = fwd_nodes[0].placement();
    // Find a key where node 1 (us-east-1a) is NOT a replica, so node 2 (us-east-1b)
    // is the sole same-region replica.
    let key = find_key_where(&placement, "gw-fwd", |_, reps| {
        !reps.contains(&1) && reps.contains(&2)
    });
    let shard = shard_for_key(&key).as_u16();
    let resp = fwd_handles[0]
        .handler()
        .handle_v2(RequestV2 {
            request_id: 1,
            shard_id: shard,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Set {
                key: key.clone(),
                value: b"same-region-hop".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            }),
        })
        .await;
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(fwd_nodes[0].metrics().locality_forwards_total, 1);
    assert_eq!(fwd_nodes[1].metrics().coordinated_writes_total, 1);
    assert_eq!(fwd_nodes[2].metrics().coordinated_writes_total, 0);
    assert_eq!(fwd_nodes[3].metrics().coordinated_writes_total, 0);

    for h in fwd_handles {
        h.shutdown().await;
    }
    for n in fwd_nodes {
        n.shutdown().await.unwrap();
    }

    // 2. RedirectOnly hints the same-region replica (node 2).
    let mut red_nodes = Vec::new();
    let mut red_handles = Vec::new();
    for (id, region, zone) in locs {
        let (n, h) = start_actor_with_tcp(ActorNodeConfig {
            node_id: id,
            cluster_id,
            location: TopologyLocation::new(region, zone),
            replication: ReplicationConfig {
                replication_factor: 2,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::One,
                read_consistency: ReadConsistency::LocalOne,
            },
            routing_policy: ActorRoutingPolicy::RedirectOnly,
            ..ActorNodeConfig::default()
        })
        .await;
        red_nodes.push(n);
        red_handles.push(h);
    }
    ActorClusterMesh::form(&red_nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let red_resp = red_handles[0]
        .handler()
        .handle_v2(RequestV2 {
            request_id: 2,
            shard_id: shard,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key }),
        })
        .await;
    assert_eq!(red_resp.status, Status::StaleRouteOrNotOwner);
    match red_resp.payload {
        ResponsePayloadV2::Redirect(r) => {
            assert_eq!(r.leader_hint, Some(2));
            assert_eq!(
                r.endpoint_hint.as_deref(),
                Some(red_nodes[1].data_endpoint())
            );
        }
        other => panic!("expected Redirect payload, got {other:?}"),
    }
    assert_eq!(red_nodes[0].metrics().redirects_total, 1);

    for h in red_handles {
        h.shutdown().await;
    }
    for n in red_nodes {
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn az_outage_death_watch_survives_with_zero_election_and_quorum_reads() {
    let cluster_id = *b"homekv-az-fail-1";
    let zones = ["us-east-1a", "us-east-1b", "us-east-1c"];
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (idx, zone) in zones.iter().enumerate() {
        let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
            node_id: (idx + 1) as u64,
            cluster_id,
            location: TopologyLocation::new("us-east-1", *zone),
            replication: ReplicationConfig {
                replication_factor: 3,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::Quorum {
                    timeout: Duration::from_secs(2),
                },
                read_consistency: ReadConsistency::Quorum {
                    timeout: Duration::from_secs(2),
                },
            },
            ..ActorNodeConfig::default()
        })
        .await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let client = HomeKvClient::connect(ClientConfig::new(vec![
        handles[1].endpoint(),
        handles[2].endpoint(),
    ]))
    .await
    .unwrap();
    client.refresh_topology(None).await.unwrap();

    for i in 0..15u32 {
        client
            .set(format!("az-b-{i}"), format!("v-{i}"))
            .send()
            .await
            .unwrap();
        let tok = IdempotencyToken {
            client_id: 55,
            seq_no: i as u64 + 1,
        };
        let r = client
            .execute_command_with_token(
                DataCommand::IncrBy {
                    key: format!("az-c-{i}").into_bytes(),
                    delta: (i + 1) as i64,
                },
                Some(tok),
            )
            .await
            .unwrap();
        assert_eq!(r, DataResponse::Int((i + 1) as i64));
    }

    // Entire AZ `us-east-1a` fails -> Death Watch triggers on `1b` and `1c`.
    let pre_epoch = nodes[1].placement().epoch();
    let h0 = handles.remove(0);
    let n0 = nodes.remove(0);
    h0.shutdown().await;
    n0.shutdown().await.unwrap();

    for survivor in &nodes {
        let p = survivor
            .wait_for_max_members(2, Duration::from_secs(5))
            .await
            .unwrap();
        assert!(p.epoch() > pre_epoch);
        assert!(survivor.metrics().peer_terminations_observed >= 1);
    }

    client.refresh_topology(Some(pre_epoch + 1)).await.unwrap();
    for i in 0..15u32 {
        assert_eq!(
            client.get::<String>(format!("az-b-{i}")).await.unwrap(),
            Some(format!("v-{i}"))
        );
        assert_eq!(
            client.counter(format!("az-c-{i}")).get().await.unwrap(),
            Some((i + 1) as i64)
        );
    }

    // New quorum writes continue immediately with zero leader-election pause.
    client.set("post-az-loss", "alive").send().await.unwrap();
    assert_eq!(
        client.get::<String>("post-az-loss").await.unwrap(),
        Some("alive".into())
    );

    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn dynamic_node_join_converges_epoch_and_merges_lww_snapshots() {
    let cluster_id = *b"homekv-join-az-4";
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (id, zone) in [(1u64, "a"), (2u64, "b"), (3u64, "c")] {
        let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
            node_id: id,
            cluster_id,
            location: TopologyLocation::new("us-east-1", zone),
            replication: ReplicationConfig {
                replication_factor: 2,
                spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
                write_consistency: WriteConsistency::Quorum {
                    timeout: Duration::from_secs(2),
                },
                read_consistency: ReadConsistency::LocalOne,
            },
            ..ActorNodeConfig::default()
        })
        .await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let client = HomeKvClient::connect(ClientConfig::new(vec![handles[0].endpoint()]))
        .await
        .unwrap();
    for i in 0..30u32 {
        client
            .set(format!("snap-{i}"), format!("sv-{i}"))
            .send()
            .await
            .unwrap();
    }

    let (node4, handle4) = start_actor_with_tcp(ActorNodeConfig {
        node_id: 4,
        cluster_id,
        location: TopologyLocation::new("us-east-1", "d"),
        replication: ReplicationConfig {
            replication_factor: 2,
            spread_policy: ReplicaSpreadPolicy::RegionAndZoneSpread,
            write_consistency: WriteConsistency::Quorum {
                timeout: Duration::from_secs(2),
            },
            read_consistency: ReadConsistency::LocalOne,
        },
        ..ActorNodeConfig::default()
    })
    .await;
    for existing in &nodes {
        node4.connect_peer(existing).await.unwrap();
    }
    nodes.push(node4.clone());
    handles.push(handle4);

    for n in &nodes {
        n.wait_for_members(4, Duration::from_secs(5)).await.unwrap();
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let epochs: BTreeSet<u64> = nodes.iter().map(|n| n.placement().epoch()).collect();
        let installed = node4.metrics().snapshots_installed_total;
        if epochs.len() == 1 && installed > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "epoch/snapshot convergence timed out: epochs={epochs:?}, installed={installed}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    client
        .refresh_topology(Some(node4.placement().epoch()))
        .await
        .unwrap();
    for i in 0..30u32 {
        assert_eq!(
            client.get::<String>(format!("snap-{i}")).await.unwrap(),
            Some(format!("sv-{i}"))
        );
    }

    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn tellus_host_passivation_and_fixed_metrics_cardinality() {
    let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
        node_id: 1,
        cluster_id: *b"homekv-host-p-01",
        shard_idle_passivation: Some(Duration::from_millis(80)),
        ..ActorNodeConfig::default()
    })
    .await;

    let mut picked = Vec::new();
    let mut seen_shards = BTreeSet::new();
    for i in 0..10_000u32 {
        let key = format!("pass-{i}").into_bytes();
        let shard = shard_for_key(&key).as_u16();
        if seen_shards.insert(shard) {
            picked.push(key);
            if picked.len() == 3 {
                break;
            }
        }
    }

    for key in &picked {
        node.execute(
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b"alive".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();
    }
    assert_eq!(node.metrics().shard_spawns_total, 3);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if node.metrics().shard_passivations_total >= 3 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected >= 3 passivations, got {}",
            node.metrics().shard_passivations_total
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let recovered_val = node
        .execute(
            None,
            DataCommand::Get {
                key: picked[0].clone(),
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        recovered_val,
        DataResponse::OptBytes(Some(b"alive".to_vec()))
    );
    assert!(node.metrics().shard_spawns_total >= 4);
    assert!(node.metrics().persistence_recoveries_total >= 1);

    let snap = node.metrics();
    assert_eq!(ActorClusterMetricsSnapshot::SERIES_COUNT, 24);
    assert_eq!(snap.series().len(), 24);
    let json_val = serde_json::to_value(snap).unwrap();
    assert_eq!(json_val.as_object().unwrap().len(), 24);

    handle.shutdown().await;
    node.shutdown().await.unwrap();
}

#[tokio::test]
async fn linearizable_0rtt_bodega_roster_lease_local_reads_anywhere_and_1rtt_primary_writes() {
    let cluster_id = *b"homekv-bodega-01";
    let zones = ["us-east-1a", "us-east-1b", "us-east-1c"];
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (idx, zone) in zones.iter().enumerate() {
        let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
            node_id: (idx + 1) as u64,
            cluster_id,
            location: TopologyLocation::new("us-east-1", *zone),
            replication: ReplicationConfig::linearizable(3, Duration::from_secs(2)),
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            ..ActorNodeConfig::default()
        })
        .await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let key = find_key_where(&nodes[0].placement(), "bodega", |_s, reps| reps[0] == 1);
    let primary = &nodes[0];
    let backup_b = &nodes[1];
    let backup_c = &nodes[2];

    // 1. Cold shard fences once, then commits 5 consecutive updates in 1 parallel RTT each.
    for i in 1..=5u32 {
        primary
            .execute(
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: format!("val-{i}").into_bytes(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(primary.metrics().shard_fences_total, 1);
    assert_eq!(primary.metrics().fast_path_writes_total, 5);

    // 2. Primary serves clean linearizable read locally in 0 RTT.
    let p_read = primary
        .execute(None, DataCommand::Get { key: key.clone() })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p_read, DataResponse::OptBytes(Some(b"val-5".to_vec())));
    assert_eq!(primary.metrics().local_lease_reads_total, 1);

    // 3. Backups acquire Bodega Roster Lease on first read, then serve 0-RTT locally!
    for backup in [backup_b, backup_c] {
        let r1 = backup
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r1, DataResponse::OptBytes(Some(b"val-5".to_vec())));
        let r2 = backup
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r2, DataResponse::OptBytes(Some(b"val-5".to_vec())));
        assert!(
            backup.metrics().local_lease_reads_total >= 1,
            "expected backup node {} to serve 0-RTT local lease read",
            backup.node_id()
        );
    }

    // 4. Subsequent primary write covers active leased roster; backups see val-6 immediately in 0 RTT.
    let b_local_before = backup_b.metrics().local_lease_reads_total;
    let c_local_before = backup_c.metrics().local_lease_reads_total;
    primary
        .execute(
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b"val-6".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();

    // Give SlotCommit a moment to land if still in flight (Wait: dirty hold guarantees safety either way!).
    assert_eq!(
        backup_b
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptBytes(Some(b"val-6".to_vec()))
    );
    assert_eq!(
        backup_c
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptBytes(Some(b"val-6".to_vec()))
    );
    assert!(backup_b.metrics().local_lease_reads_total > b_local_before);
    assert!(backup_c.metrics().local_lease_reads_total > c_local_before);

    // 5. Verify all 6 data structures through HomeKvClient under Linearizable mode.
    let client = HomeKvClient::connect(ClientConfig::new(vec![handles[1].endpoint()]))
        .await
        .unwrap();
    assert!(
        client
            .set("lin:str", "ok")
            .nx()
            .send()
            .await
            .unwrap()
            .applied
    );
    assert_eq!(client.counter("lin:ctr").incr_by(3).await.unwrap(), 3);
    assert_eq!(client.hash("lin:hash").set("f", "v").await.unwrap(), 1);
    assert_eq!(client.list("lin:list").rpush(["a", "b"]).await.unwrap(), 2);
    assert_eq!(client.set_of("lin:set").add(["x", "y"]).await.unwrap(), 2);
    assert_eq!(client.zset("lin:zset").add([(2.5, "m")]).await.unwrap(), 1);
    assert_eq!(
        client.get::<String>("lin:str").await.unwrap(),
        Some("ok".into())
    );
    assert_eq!(client.counter("lin:ctr").get().await.unwrap(), Some(3));
    assert_eq!(
        client.hash("lin:hash").get::<String>("f").await.unwrap(),
        Some("v".into())
    );
    assert_eq!(client.list("lin:list").len().await.unwrap(), 2);
    assert!(client.set_of("lin:set").is_member("y").await.unwrap());
    assert_eq!(client.zset("lin:zset").score("m").await.unwrap(), Some(2.5));

    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn linearizable_concurrent_multi_az_rmw_counter_cas_lock_and_realtime_order() {
    let cluster_id = *b"homekv-lin-conc1";
    let zones = ["us-east-1a", "us-east-1b", "us-east-1c"];
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (idx, zone) in zones.iter().enumerate() {
        let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
            node_id: (idx + 1) as u64,
            cluster_id,
            location: TopologyLocation::new("us-east-1", *zone),
            replication: ReplicationConfig::linearizable(3, Duration::from_secs(5)),
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            ..ActorNodeConfig::default()
        })
        .await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    // Part A: 120 concurrent Incrs across all 3 AZs -> strict permutation of 1..=120.
    let ctr_key = b"lin-conc-ctr".to_vec();
    let mut tasks = Vec::new();
    for node in &nodes {
        let n = node.clone();
        let k = ctr_key.clone();
        tasks.push(tokio::spawn(async move {
            let mut vals = Vec::with_capacity(40);
            for _ in 0..40 {
                let res = n
                    .execute(None, DataCommand::Incr { key: k.clone() })
                    .await
                    .unwrap()
                    .unwrap();
                match res {
                    DataResponse::Int(v) => vals.push(v),
                    other => panic!("unexpected Incr response: {other:?}"),
                }
            }
            vals
        }));
    }
    let mut all_vals = Vec::with_capacity(120);
    for t in tasks {
        all_vals.extend(t.await.unwrap());
    }
    all_vals.sort_unstable();
    let expected: Vec<i64> = (1..=120).collect();
    assert_eq!(all_vals, expected, "lost or duplicated concurrent Incr!");

    for node in &nodes {
        assert_eq!(
            node.execute(
                None,
                DataCommand::GetInt {
                    key: ctr_key.clone()
                }
            )
            .await
            .unwrap()
            .unwrap(),
            DataResponse::OptInt(Some(120))
        );
    }

    // Part B: 20 rounds of concurrent 3-AZ Set IfAbsent lock acquisition -> strictly 1 winner.
    for round in 0..20u32 {
        let lock_key = format!("lin-lock-{round}").into_bytes();
        let mut racers = Vec::new();
        for node in &nodes {
            let n = node.clone();
            let k = lock_key.clone();
            let owner = format!("owner-{}", n.node_id()).into_bytes();
            racers.push(tokio::spawn(async move {
                let res = n
                    .execute(
                        None,
                        DataCommand::Set {
                            key: k,
                            value: owner,
                            condition: SetCondition::IfAbsent,
                            ttl: TtlSpec::Clear,
                            return_prev: false,
                        },
                    )
                    .await
                    .unwrap()
                    .unwrap();
                match res {
                    DataResponse::Mutation(m) => (n.node_id(), m.applied, m.version),
                    other => panic!("unexpected Set response: {other:?}"),
                }
            }));
        }
        let mut winners = Vec::new();
        for r in racers {
            let (nid, applied, version) = r.await.unwrap();
            if applied {
                winners.push((nid, version));
            }
        }
        assert_eq!(
            winners.len(),
            1,
            "round {round} had {} Set IfAbsent winners",
            winners.len()
        );
        let (win_nid, win_ver) = winners[0];
        let reader_idx = (win_nid as usize) % nodes.len();
        assert_eq!(
            nodes[reader_idx]
                .execute(
                    None,
                    DataCommand::Get {
                        key: lock_key.clone()
                    }
                )
                .await
                .unwrap()
                .unwrap(),
            DataResponse::OptBytes(Some(format!("owner-{win_nid}").into_bytes()))
        );

        // Concurrent Del IfVersion(win_ver) -> strictly 1 delete succeeds.
        let mut deleters = Vec::new();
        for node in &nodes {
            let n = node.clone();
            let k = lock_key.clone();
            deleters.push(tokio::spawn(async move {
                match n
                    .execute(
                        None,
                        DataCommand::Del {
                            key: k,
                            condition: DeleteCondition::IfVersion(win_ver),
                            return_prev: false,
                        },
                    )
                    .await
                    .unwrap()
                    .unwrap()
                {
                    DataResponse::Mutation(m) => m.applied,
                    other => panic!("unexpected Del response: {other:?}"),
                }
            }));
        }
        let mut deleted_count = 0usize;
        for d in deleters {
            if d.await.unwrap() {
                deleted_count += 1;
            }
        }
        assert_eq!(
            deleted_count, 1,
            "round {round} had {deleted_count} Del IfVersion winners"
        );
    }

    // Part C: Real-time version monotonicity across all 3 AZs.
    let rt_key = b"lin-rt-ver".to_vec();
    let mut last_ver = 0u64;
    for step in 0..20usize {
        let writer = &nodes[step % nodes.len()];
        let ver = match writer
            .execute(
                None,
                DataCommand::Set {
                    key: rt_key.clone(),
                    value: format!("s-{step}").into_bytes(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap()
        {
            DataResponse::Mutation(m) => m.version,
            other => panic!("unexpected Set response: {other:?}"),
        };
        assert!(ver > last_ver);
        last_ver = ver;
        for node in &nodes {
            match node
                .execute(
                    None,
                    DataCommand::GetWithMeta {
                        key: rt_key.clone(),
                    },
                )
                .await
                .unwrap()
                .unwrap()
            {
                DataResponse::BytesWithMeta(Some(meta)) => {
                    assert!(
                        meta.version >= last_ver,
                        "real-time version inversion on node {}: {} < {}",
                        node.node_id(),
                        meta.version,
                        last_ver
                    );
                }
                other => panic!("unexpected GetWithMeta response: {other:?}"),
            }
        }
    }

    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn linearizable_multi_region_regional_leases_epoch_fenced_failover_and_idempotent_retry() {
    let cluster_id = *b"homekv-mr-bodega";
    let locs = [
        (1u64, "us-east-1", "us-east-1a"),
        (2u64, "us-east-1", "us-east-1b"),
        (3u64, "eu-west-1", "eu-west-1a"),
    ];
    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (id, region, zone) in locs {
        let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
            node_id: id,
            cluster_id,
            location: TopologyLocation::new(region, zone),
            replication: ReplicationConfig::linearizable_local_region_leases(
                3,
                Duration::from_secs(2),
            ),
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            ..ActorNodeConfig::default()
        })
        .await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let key = find_key_where(&nodes[0].placement(), "mr-lin", |_s, reps| reps[0] == 1);
    let node1 = nodes[0].clone();
    let node2 = nodes[1].clone();
    let node3 = nodes[2].clone();
    let handle1 = handles.remove(0);
    let handle2 = handles.remove(0);
    let handle3 = handles.remove(0);

    // 1. Write Incr with IdempotencyToken on primary (node 1, us-east-1a).
    let tok = IdempotencyToken {
        client_id: 77,
        seq_no: 1,
    };
    assert_eq!(
        node1
            .execute(Some(tok), DataCommand::Incr { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(1)
    );

    // 2. Same-region backup (node 2, us-east-1b) acquires lease and serves 0-RTT locally.
    for _ in 0..2 {
        assert_eq!(
            node2
                .execute(None, DataCommand::GetInt { key: key.clone() })
                .await
                .unwrap()
                .unwrap(),
            DataResponse::OptInt(Some(1))
        );
    }
    assert!(
        node2.metrics().local_lease_reads_total >= 1,
        "expected same-region backup to hold Bodega Roster Lease"
    );

    // 3. Remote-region backup (node 3, eu-west-1a) stays lease-free under SameRegion scope.
    for _ in 0..2 {
        assert_eq!(
            node3
                .execute(None, DataCommand::GetInt { key: key.clone() })
                .await
                .unwrap()
                .unwrap(),
            DataResponse::OptInt(Some(1))
        );
    }
    assert_eq!(
        node3.metrics().local_lease_reads_total,
        0,
        "remote-region replica must not acquire lease under SameRegion scope"
    );

    // 4. Crash primary (node 1). Survivors fence, wait out guard if needed, and dedup token retry!
    handle1.shutdown().await;
    node1.shutdown().await.unwrap();
    node2
        .wait_for_max_members(2, Duration::from_secs(5))
        .await
        .unwrap();
    node3
        .wait_for_max_members(2, Duration::from_secs(5))
        .await
        .unwrap();

    // Retry same Incr token on node 2 -> must return cached Int(1), zero double-increment!
    assert_eq!(
        node2
            .execute(Some(tok), DataCommand::Incr { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(1)
    );
    // Conflicting command payload with same token on node 3 -> IdempotencyConflict!
    assert_eq!(
        node3
            .execute(Some(tok), DataCommand::Decr { key: key.clone() })
            .await
            .unwrap(),
        Err(DataError::IdempotencyConflict)
    );
    assert_eq!(
        node3
            .execute(None, DataCommand::GetInt { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptInt(Some(1))
    );

    // 5. Dynamic 4th node join receives snapshot handoff and sees committed value + token.
    let (node4, handle4) = start_actor_with_tcp(ActorNodeConfig {
        node_id: 4,
        cluster_id,
        location: TopologyLocation::new("eu-west-1", "eu-west-1b"),
        replication: ReplicationConfig::linearizable_local_region_leases(3, Duration::from_secs(2)),
        routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
        ..ActorNodeConfig::default()
    })
    .await;
    node2.connect_peer(&node4).await.unwrap();
    node3.connect_peer(&node4).await.unwrap();
    node4.connect_peer(&node2).await.unwrap();
    node4.connect_peer(&node3).await.unwrap();
    node4
        .wait_for_members(3, Duration::from_secs(5))
        .await
        .unwrap();
    node2
        .wait_for_members(3, Duration::from_secs(5))
        .await
        .unwrap();
    node3
        .wait_for_members(3, Duration::from_secs(5))
        .await
        .unwrap();

    assert_eq!(
        node4
            .execute(None, DataCommand::GetInt { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptInt(Some(1))
    );
    assert_eq!(
        node4
            .execute(Some(tok), DataCommand::Incr { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(1)
    );

    // 6. Minority fail-closed: kill node 3 and node 4 -> only node 2 (1/3) survives!
    handle3.shutdown().await;
    handle4.shutdown().await;
    node3.shutdown().await.unwrap();
    node4.shutdown().await.unwrap();
    node2
        .wait_for_max_members(1, Duration::from_secs(5))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(160)).await;

    assert!(matches!(
        node2
            .execute(
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: b"nope".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                }
            )
            .await,
        Err(ActorNodeError::QuorumTimeout)
    ));
    assert!(matches!(
        node2.execute(None, DataCommand::GetInt { key }).await,
        Err(ActorNodeError::QuorumTimeout)
    ));

    handle2.shutdown().await;
    node2.shutdown().await.unwrap();
}

#[tokio::test]
async fn real_two_process_multi_az_tellus_quic_leaderless_e2e() {
    if std::env::var("HOMEKV_ACTOR_QUIC_CHILD").as_deref() == Ok("1") {
        let seed_addr: SocketAddr = std::env::var("HOMEKV_ACTOR_SEED_QUIC")
            .expect("HOMEKV_ACTOR_SEED_QUIC missing")
            .parse()
            .expect("valid seed SocketAddr");
        let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
            node_id: 2,
            cluster_id: *b"homekv-quic-maz1",
            location: TopologyLocation::new("us-east-1", "us-east-1b"),
            replication: ReplicationConfig::linearizable(2, Duration::from_secs(3)),
            remoting: Some(ActorQuicRemotingConfig::dev_join(
                "127.0.0.1:0".parse().unwrap(),
                vec![seed_addr],
            )),
            ..ActorNodeConfig::default()
        })
        .await;
        node.wait_for_members(2, Duration::from_secs(15))
            .await
            .unwrap();
        println!("READY {}", handle.endpoint());
        std::io::stdout().flush().unwrap();

        tokio::task::spawn_blocking(|| {
            let mut buf = [0u8; 16];
            let _ = std::io::stdin().read(&mut buf);
        })
        .await
        .unwrap();

        handle.shutdown().await;
        node.shutdown().await.unwrap();
        return;
    }

    let (node1, handle1) = start_actor_with_tcp(ActorNodeConfig {
        node_id: 1,
        cluster_id: *b"homekv-quic-maz1",
        location: TopologyLocation::new("us-east-1", "us-east-1a"),
        replication: ReplicationConfig::linearizable(2, Duration::from_secs(3)),
        remoting: Some(ActorQuicRemotingConfig::dev_form(
            "127.0.0.1:0".parse().unwrap(),
        )),
        ..ActorNodeConfig::default()
    })
    .await;
    let seed_quic = node1.quic_addr().await.expect("QUIC addr bound");

    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(exe)
        .arg("--exact")
        .arg("real_two_process_multi_az_tellus_quic_leaderless_e2e")
        .arg("--nocapture")
        .env("HOMEKV_ACTOR_QUIC_CHILD", "1")
        .env("HOMEKV_ACTOR_SEED_QUIC", seed_quic.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn child actor process");

    let child_stdin = child.stdin.take().unwrap();
    let child_stdout = child.stdout.take().unwrap();
    let (child_ready, _stdout_drain) = {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let drain_task = tokio::task::spawn_blocking(move || {
            let reader = BufReader::new(child_stdout);
            let mut tx = Some(tx);
            for line in reader.lines() {
                let Ok(line) = line else {
                    break;
                };
                if let Some(ep) = line.strip_prefix("READY ") {
                    if let Some(sender) = tx.take() {
                        let _ = sender.send(ep.to_string());
                    }
                }
            }
        });
        let ep = rx.await.expect("child exited before printing READY");
        (ep, drain_task)
    };

    let placement = node1
        .wait_for_members(2, Duration::from_secs(15))
        .await
        .unwrap();
    assert_eq!(placement.members().len(), 2);
    assert_eq!(
        placement.member(2).unwrap().location,
        TopologyLocation::new("us-east-1", "us-east-1b")
    );
    assert_eq!(placement.member(2).unwrap().data_endpoint, child_ready);

    // Connect two HomeKvClients — one to AZ-a (node 1), one to AZ-b (node 2),
    // with distinct client IDs (ClientConfig defaults to a deterministic seed).
    let client_a =
        HomeKvClient::connect(ClientConfig::new(vec![handle1.endpoint()]).with_client_id(101))
            .await
            .unwrap();
    let client_b = HomeKvClient::connect(ClientConfig::new(vec![child_ready]).with_client_id(202))
        .await
        .unwrap();
    let snap = client_a.refresh_topology(None).await.unwrap();
    assert_eq!(snap.nodes.len(), 2);

    // Cross-process QUIC linearizable CAS (Set IfAbsent) + Counter Incr + 0-RTT lease read.
    assert!(
        client_a
            .set("quic-lin-cas", "winner-a")
            .nx()
            .send()
            .await
            .unwrap()
            .applied
    );
    assert!(
        !client_b
            .set("quic-lin-cas", "loser-b")
            .nx()
            .send()
            .await
            .unwrap()
            .applied
    );
    assert_eq!(
        client_b.get::<String>("quic-lin-cas").await.unwrap(),
        Some("winner-a".into())
    );
    assert_eq!(client_a.counter("quic-lin-ctr").incr().await.unwrap(), 1);
    assert_eq!(client_b.counter("quic-lin-ctr").incr().await.unwrap(), 2);
    assert_eq!(
        client_b.get::<String>("quic-lin-cas").await.unwrap(),
        Some("winner-a".into())
    );
    assert!(node1.metrics().fast_path_writes_total >= 1);

    // Close child stdin -> graceful tellus::cluster::leave() + Death Watch.
    drop(child_stdin);
    let status = tokio::task::spawn_blocking(move || child.wait().unwrap())
        .await
        .unwrap();
    assert!(status.success(), "child process failed: {status:?}");

    let post_leave = node1
        .wait_for_max_members(1, Duration::from_secs(15))
        .await
        .unwrap();
    assert_eq!(post_leave.members().len(), 1);
    assert!(node1.metrics().peer_terminations_observed >= 1);

    handle1.shutdown().await;
    node1.shutdown().await.unwrap();
}

#[tokio::test]
async fn actor_wal_store_satisfies_official_tellus_persistence_contracts() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "homekv-actor-contract-integ-{}-{nonce}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let store = ActorWalStore::open(ActorWalConfig::new(&dir).with_fsync(false)).unwrap();
    tellus::persistence_tests::event_store_contract(store.clone()).await;
    tellus::persistence_tests::snapshot_store_contract(store.clone()).await;
    tellus::persistence_tests::snapshot_with_event_tail(store.clone(), store).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn actor_disk_persistence_full_cluster_reboot_snapshot_tail_and_dedup_recovery() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base_dir = std::env::temp_dir().join(format!(
        "homekv-actor-reboot-dedup-{}-{nonce}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&base_dir);
    let cluster_id = *b"homekv-disk-rbt1";
    let zones = ["us-east-1a", "us-east-1b", "us-east-1c"];

    let start_three = |dirs: &[std::path::PathBuf]| {
        let dirs = dirs.to_vec();
        async move {
            let mut nodes = Vec::new();
            let mut handles = Vec::new();
            for (idx, zone) in zones.iter().enumerate() {
                let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
                    node_id: (idx + 1) as u64,
                    cluster_id,
                    location: TopologyLocation::new("us-east-1", *zone),
                    replication: ReplicationConfig::linearizable(3, Duration::from_secs(3)),
                    routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
                    persistence: ActorPersistenceConfig::Disk(
                        ActorWalConfig::new(&dirs[idx])
                            .with_fsync(true)
                            .with_snapshot_every_n_events(std::num::NonZeroU64::new(4))
                            .with_segment_max_bytes(512),
                    ),
                    ..ActorNodeConfig::default()
                })
                .await;
                nodes.push(node);
                handles.push(handle);
            }
            ActorClusterMesh::form(&nodes, Duration::from_secs(5))
                .await
                .unwrap();
            (nodes, handles)
        }
    };

    let dirs: Vec<std::path::PathBuf> = (1..=3)
        .map(|i| base_dir.join(format!("node-{i}")))
        .collect();
    let (nodes, handles) = start_three(&dirs).await;

    // Issue 22 distinct tokenized Incrs on the SAME key (> MAX_KEY_RECENT_TOKENS = 16)
    // so early tokens can only survive via shard-wide DedupTable snapshotting & recovery!
    let key = b"reboot-dedup-ctr".to_vec();
    let target_shard = shard_for_key(&key).as_u16();
    let mut tokens = Vec::new();
    for seq in 1..=22u64 {
        let tok = IdempotencyToken {
            client_id: 9001,
            seq_no: seq,
        };
        let res = nodes[seq as usize % 3]
            .execute(Some(tok), DataCommand::Incr { key: key.clone() })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(res, DataResponse::Int(seq as i64));
        tokens.push(tok);
    }
    // Additional tail write after snapshot boundary (23rd mutation).
    let tail_tok = IdempotencyToken {
        client_id: 9001,
        seq_no: 23,
    };
    assert_eq!(
        nodes[0]
            .execute(Some(tail_tok), DataCommand::Incr { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(23)
    );
    tokens.push(tail_tok);

    // Wait briefly for last async SlotCommit replication to settle on all 3 disks.
    let settle_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if nodes.iter().all(|n| {
            n.metrics().persistence_snapshots_saved_total >= 1
                && n.metrics().wal_events_persisted_total >= 20
        }) {
            break;
        }
        if tokio::time::Instant::now() >= settle_deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    for n in &nodes {
        assert!(n.metrics().wal_appends_total >= 1);
        assert!(n.metrics().persistence_snapshots_saved_total >= 1);
        assert!(n.persisted_shards().contains(&target_shard));
    }

    // Full 3-node shutdown.
    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }

    // Restart all 3 nodes purely from disk.
    let (restarted, restarted_handles) = start_three(&dirs).await;
    for n in &restarted {
        // Reboot-seeded touched_shards (audit bug #9) must include target_shard immediately.
        assert!(n.persisted_shards().contains(&target_shard));
    }
    assert_eq!(
        restarted[1]
            .execute(None, DataCommand::GetInt { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptInt(Some(23))
    );
    assert!(restarted
        .iter()
        .any(|n| n.metrics().persistence_recoveries_total >= 1));

    // Replaying token #1 (evicted from inline recent_tokens cap of 16) MUST still dedup
    // via recovered shard-wide DedupTable (audit bug #8)!
    assert_eq!(
        restarted[0]
            .execute(Some(tokens[0]), DataCommand::Incr { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(1)
    );
    // Replaying token #23 (in WAL tail after snapshot) MUST also dedup!
    assert_eq!(
        restarted[2]
            .execute(Some(tail_tok), DataCommand::Incr { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(23)
    );
    // Conflicting op on token #1 -> IdempotencyConflict.
    assert_eq!(
        restarted[2]
            .execute(Some(tokens[0]), DataCommand::Decr { key: key.clone() })
            .await
            .unwrap(),
        Err(DataError::IdempotencyConflict)
    );
    // Counter value must remain strictly 23.
    assert_eq!(
        restarted[0]
            .execute(None, DataCommand::GetInt { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptInt(Some(23))
    );

    // Join a brand-new 4th node after reboot: survivors must push target_shard
    // snapshot via reboot-seeded touched_shards!
    let (node4, handle4) = start_actor_with_tcp(ActorNodeConfig {
        node_id: 4,
        cluster_id,
        location: TopologyLocation::new("eu-west-1", "eu-west-1a"),
        replication: ReplicationConfig::linearizable(3, Duration::from_secs(3)),
        routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
        ..ActorNodeConfig::default()
    })
    .await;
    for existing in &restarted {
        node4.connect_peer(existing).await.unwrap();
    }
    for n in &restarted {
        n.wait_for_members(4, Duration::from_secs(5)).await.unwrap();
    }
    node4
        .wait_for_members(4, Duration::from_secs(5))
        .await
        .unwrap();

    let handoff_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if node4.metrics().snapshots_installed_total > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < handoff_deadline,
            "node4 did not receive post-reboot snapshot handoff via touched_shards"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        node4
            .execute(None, DataCommand::GetInt { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptInt(Some(23))
    );
    assert_eq!(
        node4
            .execute(Some(tokens[0]), DataCommand::Incr { key })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(1)
    );

    handle4.shutdown().await;
    node4.shutdown().await.unwrap();
    for h in restarted_handles {
        h.shutdown().await;
    }
    for n in restarted {
        n.shutdown().await.unwrap();
    }
    let _ = std::fs::remove_dir_all(&base_dir);
}

#[tokio::test]
async fn same_node_crash_reboot_enforces_full_quiet_guard_and_corrupt_disk_fails_closed() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base_dir = std::env::temp_dir().join(format!(
        "homekv-actor-guard-corrupt-{}-{nonce}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&base_dir);
    let cluster_id = *b"homekv-guard-c01";
    let dirs: Vec<std::path::PathBuf> = (1..=3).map(|i| base_dir.join(format!("n{i}"))).collect();
    let zones = ["us-east-1a", "us-east-1b", "us-east-1c"];

    let mut nodes = Vec::new();
    let mut handles = Vec::new();
    for (idx, zone) in zones.iter().enumerate() {
        let (node, handle) = start_actor_with_tcp(ActorNodeConfig {
            node_id: (idx + 1) as u64,
            cluster_id,
            location: TopologyLocation::new("us-east-1", *zone),
            replication: ReplicationConfig::linearizable(3, Duration::from_secs(3)),
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            persistence: ActorPersistenceConfig::Disk(
                ActorWalConfig::new(&dirs[idx])
                    .with_fsync(true)
                    .with_snapshot_every_n_events(std::num::NonZeroU64::new(2)),
            ),
            ..ActorNodeConfig::default()
        })
        .await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    // Pick a key where node 1 is the primary replica.
    let key = find_key_where(&nodes[0].placement(), "same-nid", |_s, reps| reps[0] == 1);
    let shard_id = shard_for_key(&key).as_u16();
    nodes[0]
        .execute(
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b"v1".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();

    // Crash and IMMEDIATELY restart node 1 with the SAME node_id (1).
    let h0 = handles.remove(0);
    let n0 = nodes.remove(0);
    h0.shutdown().await;
    n0.shutdown().await.unwrap();
    let restart_start = std::time::Instant::now();
    let (n0_reboot, h0_reboot) = start_actor_with_tcp(ActorNodeConfig {
        node_id: 1,
        cluster_id,
        location: TopologyLocation::new("us-east-1", zones[0]),
        replication: ReplicationConfig::linearizable(3, Duration::from_secs(3)),
        routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
        persistence: ActorPersistenceConfig::Disk(
            ActorWalConfig::new(&dirs[0])
                .with_fsync(true)
                .with_snapshot_every_n_events(std::num::NonZeroU64::new(2)),
        ),
        ..ActorNodeConfig::default()
    })
    .await;
    for peer in &nodes {
        n0_reboot.connect_peer(peer).await.unwrap();
    }
    n0_reboot
        .wait_for_members(3, Duration::from_secs(5))
        .await
        .unwrap();
    for peer in &nodes {
        peer.wait_for_members(3, Duration::from_secs(5))
            .await
            .unwrap();
    }
    // Re-fencing with the same node_id must honor the remaining quiet guard (no 0ms shortcut).
    n0_reboot
        .execute(
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b"v2".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        restart_start.elapsed() >= Duration::from_millis(120),
        "same-node_id restart bypassed quiet guard: elapsed={:?}",
        restart_start.elapsed()
    );
    assert_eq!(
        nodes[0]
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptBytes(Some(b"v2".to_vec()))
    );

    h0_reboot.shutdown().await;
    n0_reboot.shutdown().await.unwrap();
    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }

    // Inject orphan tmp + torn tail on node 1 newest segment -> clean recovery.
    let wal_ro = ActorWalStore::open(ActorWalConfig::new(&dirs[0])).unwrap();
    let pid = shard_persistence_id(1, shard_id);
    let stream_dir = wal_ro.stream_dir(&pid).unwrap();
    drop(wal_ro);

    std::fs::write(stream_dir.join("snapshot.dat.tmp"), b"orphan").unwrap();
    let wal_seg = stream_dir.join("wal_0000000000000000.log");
    let orig_wal = std::fs::read(&wal_seg).unwrap();
    let mut torn = orig_wal.clone();
    torn.extend_from_slice(b"HKVAW");
    std::fs::write(&wal_seg, &torn).unwrap();

    let recovered = ActorClusterNode::start(ActorNodeConfig {
        node_id: 1,
        cluster_id,
        persistence: ActorPersistenceConfig::Disk(ActorWalConfig::new(&dirs[0])),
        ..ActorNodeConfig::default()
    })
    .await
    .unwrap();
    assert_eq!(recovered.wal_stats().unwrap().orphan_tmps_removed, 1);
    assert_eq!(recovered.wal_stats().unwrap().torn_tails_truncated, 1);
    recovered.shutdown().await.unwrap();

    // Corrupt WAL -> ActorClusterNode::start fails closed.
    let mut bad_wal = orig_wal.clone();
    let last = bad_wal.len() - 1;
    bad_wal[last] ^= 0x01;
    std::fs::write(&wal_seg, &bad_wal).unwrap();
    assert!(matches!(
        ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id,
            persistence: ActorPersistenceConfig::Disk(ActorWalConfig::new(&dirs[0])),
            ..ActorNodeConfig::default()
        })
        .await,
        Err(ActorNodeError::Persistence(_))
    ));
    std::fs::write(&wal_seg, &orig_wal).unwrap();

    // Corrupt snapshot.dat -> fail closed.
    let snap_path = stream_dir.join("snapshot.dat");
    let orig_snap = std::fs::read(&snap_path).unwrap();
    let mut bad_snap = orig_snap.clone();
    bad_snap[0] ^= 0xFF;
    std::fs::write(&snap_path, &bad_snap).unwrap();
    assert!(matches!(
        ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id,
            persistence: ActorPersistenceConfig::Disk(ActorWalConfig::new(&dirs[0])),
            ..ActorNodeConfig::default()
        })
        .await,
        Err(ActorNodeError::Persistence(_))
    ));
    std::fs::write(&snap_path, &orig_snap).unwrap();

    // Corrupt id.bin -> fail closed.
    let id_path = stream_dir.join("id.bin");
    let orig_id = std::fs::read(&id_path).unwrap();
    let mut bad_id = orig_id.clone();
    bad_id[0] ^= 0xFF;
    std::fs::write(&id_path, &bad_id).unwrap();
    assert!(matches!(
        ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id,
            persistence: ActorPersistenceConfig::Disk(ActorWalConfig::new(&dirs[0])),
            ..ActorNodeConfig::default()
        })
        .await,
        Err(ActorNodeError::Persistence(_))
    ));

    let _ = std::fs::remove_dir_all(&base_dir);
}
