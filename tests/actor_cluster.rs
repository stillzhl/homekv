//! Production replication and ingress tests. The controller separately
//! replays exact partition and restart histories in symbolics/probes/actor.rs.
use std::sync::Arc;
use std::time::Duration;

use homekv::actor::{ActorNode, ClusterConfig, Member};
use homekv::client::{ClientConfig, HomeKvClient};
use homekv::data_model::{DataCommand, IdempotencyToken, SetCondition, TtlSpec};
use homekv::data_plane::{RequestPayloadV2, RequestV2, ResponsePayloadV2, Status};
use homekv::data_plane_runtime::RequestHandlerV2;
use homekv::storage::{shard_for_key, LOGICAL_SHARD_COUNT};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

async fn cluster(n: u64) -> (ClusterConfig, Vec<(TcpListener, TcpListener)>) {
    let mut config = ClusterConfig {
        cluster_id: "actor-tests-0001".into(),
        nodes: Vec::new(),
    };
    let mut listeners = Vec::new();
    for id in 1..=n {
        let data = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.nodes.push(Member {
            id,
            data: data.local_addr().unwrap(),
            peer: peer.local_addr().unwrap(),
        });
        listeners.push((data, peer));
    }
    (config, listeners)
}

fn request(op: DataCommand) -> RequestV2 {
    RequestV2 {
        request_id: 1,
        shard_id: shard_for_key(op.key()).as_u16(),
        token: None,
        payload: RequestPayloadV2::Data(op),
    }
}

fn set(key: &[u8], value: Vec<u8>) -> RequestV2 {
    request(DataCommand::Set {
        key: key.to_vec(),
        value,
        condition: SetCondition::Always,
        ttl: TtlSpec::Clear,
        return_prev: false,
    })
}

async fn client(node: &ActorNode) -> HomeKvClient {
    HomeKvClient::connect(ClientConfig::new(vec![node.local().data.to_string()]))
        .await
        .unwrap()
}

async fn eventually(client: &HomeKvClient, key: &str, value: Option<&[u8]>) {
    timeout(Duration::from_secs(10), async {
        loop {
            if client.get_bytes(key).await.unwrap().as_deref() == value {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("replicas did not converge");
}

#[tokio::test]
async fn automatic_repair_after_partition_and_empty_restart() {
    let (config, mut sockets) = cluster(3).await;
    let (d3, p3) = sockets.pop().unwrap();
    let third = config.nodes[2].clone();
    drop((d3, p3));
    let mut workers = JoinSet::new();
    let mut clients = vec![];
    for (member, (data, peer)) in config.nodes.iter().zip(sockets) {
        let node = Arc::new(ActorNode::new(member.id, config.clone()).unwrap());
        workers.spawn(node.clone().serve(data, peer));
        clients.push(client(&node).await);
    }
    let [a, b] = &clients[..] else { unreachable!() };
    a.set("k", "one").send().await.unwrap();
    eventually(b, "k", Some(b"one")).await;
    b.set("live", Vec::new()).send().await.unwrap();
    b.del("k").await.unwrap();
    eventually(a, "k", None).await;
    eventually(a, "live", Some(b"")).await;

    // No new writes are needed to recover existing keys on an empty node.
    for _ in 0..2 {
        let data = TcpListener::bind(third.data).await.unwrap();
        let peer = TcpListener::bind(third.peer).await.unwrap();
        let node = Arc::new(ActorNode::new(3, config.clone()).unwrap());
        let task = tokio::spawn(node.clone().serve(data, peer));
        let c = client(&node).await;
        eventually(&c, "live", Some(b"")).await;
        assert_eq!(c.get_bytes("k").await.unwrap(), None);
        drop(c);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }
    workers.shutdown().await;
}

#[tokio::test]
async fn invalid_configuration_and_foreign_peer_are_rejected() {
    let (config, mut sockets) = cluster(3).await;
    assert!(ActorNode::new(4, config.clone()).is_err());
    for i in 0..4 {
        let mut bad = config.clone();
        match i {
            0 => {
                bad.nodes.pop();
            }
            1 => bad.nodes[1].id = bad.nodes[0].id,
            2 => bad.nodes[1].data = bad.nodes[0].peer,
            _ => bad.cluster_id.clear(),
        }
        assert!(ActorNode::new(1, bad).is_err());
    }
    let (_, peer) = sockets.pop().unwrap();
    let node = Arc::new(ActorNode::new(3, config.clone()).unwrap());
    let task = tokio::spawn(node.serve_peers(peer));
    let mut foreign = config;
    foreign.cluster_id = "actor-tests-0002".into();
    let intruder = ActorNode::new(1, foreign).unwrap();
    assert!(intruder.sync_peer(3).await.is_err());
    task.abort();
}

#[tokio::test]
async fn routing_validates_identity_and_rejects_unsupported_writes() {
    let (mut config, _listeners) = cluster(4).await;
    config.nodes.reverse();
    let key = b"key";
    let mut write = set(key, vec![1]);
    let non_owner = (u64::from(write.shard_id) + 3) % 4 + 1;
    let node = ActorNode::new(non_owner, config.clone()).unwrap();
    let response = node.handle_v2(write.clone()).await;
    assert_eq!(response.status, Status::StaleRouteOrNotOwner);
    let ResponsePayloadV2::Redirect(hint) = response.payload else {
        panic!("missing hint")
    };
    let owner = ActorNode::new(hint.leader_hint.unwrap(), config).unwrap();
    assert_eq!(hint.endpoint_hint, Some(owner.local().data.to_string()));
    write.shard_id = (write.shard_id + 1) % LOGICAL_SHARD_COUNT;
    assert_eq!(node.handle_v2(write).await.status, Status::WrongShard);
    for i in 0..4 {
        let mut invalid = set(key, vec![2]);
        let RequestPayloadV2::Data(DataCommand::Set { ttl, condition, .. }) = &mut invalid.payload
        else {
            unreachable!()
        };
        match i {
            0 => *ttl = TtlSpec::RelativeMs(10),
            1 => *condition = SetCondition::IfAbsent,
            2 => {
                invalid.token = Some(IdempotencyToken {
                    client_id: 1,
                    seq_no: 1,
                })
            }
            _ => invalid = request(DataCommand::Incr { key: key.to_vec() }),
        }
        assert_eq!(
            owner.handle_v2(invalid).await.status,
            Status::MalformedRequest
        );
    }
    let read = owner
        .handle_v2(request(DataCommand::Get { key: key.to_vec() }))
        .await;
    assert_eq!(
        read.payload,
        ResponsePayloadV2::Data(homekv::data_model::DataResponse::OptBytes(None))
    );
}
