// Use the real SDK, v2 sockets, Tellus mailboxes and peer transport. Drive
// repair explicitly so the controller determines exactly when partitions heal.
use homekv::actor::{ActorNode, ClusterConfig, Member};
use homekv::client::{ClientConfig, HomeKvClient};
use homekv::data_model::{DataCommand, DeleteCondition, SetCondition, TtlSpec};
use homekv::data_plane::{RequestPayloadV2, RequestV2, Status};
use homekv::data_plane_runtime::{serve_listener_v2, RequestHandlerV2};
use homekv::storage::shard_for_key;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::task::JoinSet;

async fn read(client: &HomeKvClient, key: &str) -> u8 {
    match client.get_bytes(key).await.unwrap().as_deref() {
        None => 0,
        Some(&[value]) if value != 0 => value,
        other => panic!("unexpected register bytes {other:?}"),
    }
}

// Send an independent volatile incarnation's first write without replacing
// the test's listening socket. Only that incarnation's peer frames are used.
async fn restart(config: &ClusterConfig, value: Option<u8>) {
    let node = ActorNode::new(1, config.clone()).unwrap();
    let key = b"restart".to_vec();
    let shard_id = shard_for_key(&key).as_u16();
    let op = match value {
        Some(byte) => DataCommand::Set {
            key,
            value: vec![byte],
            condition: SetCondition::Always,
            ttl: TtlSpec::Clear,
            return_prev: false,
        },
        None => DataCommand::Del {
            key,
            condition: DeleteCondition::Always,
            return_prev: false,
        },
    };
    let result = node
        .handle_v2(RequestV2 {
            request_id: 1,
            shard_id,
            token: None,
            payload: RequestPayloadV2::Data(op),
        })
        .await;
    assert_eq!(result.status, Status::Ok);
    node.sync_peer(3).await.unwrap();
}

#[tokio::test]
async fn nomos_actor_register() {
    let mut config = ClusterConfig {
        cluster_id: "homekv-actor0001".into(),
        nodes: vec![],
    };
    let mut listeners = vec![];
    for id in 1..=3 {
        let data = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.nodes.push(Member {
            id,
            data: data.local_addr().unwrap(),
            peer: peer.local_addr().unwrap(),
        });
        listeners.push((data, peer));
    }
    let mut tasks = JoinSet::new();
    let mut nodes = vec![];
    let mut clients = vec![];
    for (member, (data, peer)) in config.nodes.iter().zip(listeners) {
        let node = Arc::new(ActorNode::new(member.id, config.clone()).unwrap());
        let handler = node.clone();
        tasks.spawn(async move {
            serve_listener_v2(data, handler, Default::default(), Default::default())
                .await
                .unwrap()
        });
        let receiver = node.clone();
        tasks.spawn(async move { receiver.serve_peers(peer).await.unwrap() });
        clients.push(
            HomeKvClient::connect(ClientConfig::new(vec![member.data.to_string()]))
                .await
                .unwrap(),
        );
        nodes.push(node);
    }
    let [a, b, c] = &clients[..] else {
        unreachable!()
    };
    let mut rows = Vec::new();
    a.set("k", [11u8]).send().await.unwrap();
    b.set("k", [22u8]).send().await.unwrap();
    a.set("absent", [11u8]).send().await.unwrap();
    c.del("absent").await.unwrap();
    rows.push(("partition.a", read(a, "k").await));
    rows.push(("partition.b", read(b, "k").await));
    rows.push(("partition.c", read(c, "k").await));
    nodes[1].sync_peer(3).await.unwrap();
    nodes[0].sync_peer(3).await.unwrap();
    nodes[0].sync_peer(2).await.unwrap();
    nodes[1].sync_peer(1).await.unwrap();
    rows.push(("heal.a", read(a, "k").await));
    rows.push(("heal.b", read(b, "k").await));
    rows.push(("heal.c", read(c, "k").await));
    nodes[1].sync_peer(3).await.unwrap();
    rows.push(("duplicate", read(c, "k").await));
    rows.push(("missing-delete", read(c, "absent").await));

    a.del("k").await.unwrap();
    c.set("k", [33u8]).send().await.unwrap();
    nodes[0].sync_peer(2).await.unwrap();
    nodes[0].sync_peer(3).await.unwrap();
    rows.push(("delete", read(b, "k").await));
    rows.push(("concurrent", read(c, "k").await));
    b.set("k", [44u8]).send().await.unwrap();
    nodes[1].sync_peer(3).await.unwrap();
    rows.push(("observed-clock", read(c, "k").await));
    nodes[0].sync_peer(2).await.unwrap();
    rows.push(("stale-delete", read(b, "k").await));
    nodes[1].sync_peer(1).await.unwrap();
    a.del("k").await.unwrap();
    nodes[0].sync_peer(2).await.unwrap();
    nodes[0].sync_peer(3).await.unwrap();
    rows.push(("final.a", read(a, "k").await));
    rows.push(("final.b", read(b, "k").await));
    rows.push(("final.c", read(c, "k").await));

    a.set("restart", [11u8]).send().await.unwrap();
    nodes[0].sync_peer(2).await.unwrap();
    restart(&config, Some(55)).await;
    nodes[2].sync_peer(2).await.unwrap();
    nodes[0].sync_peer(3).await.unwrap();
    rows.push(("restart.a", read(c, "restart").await));
    rows.push(("restart.b", read(b, "restart").await));
    restart(&config, None).await;
    rows.push(("restart.delete", read(c, "restart").await));

    let body = rows
        .into_iter()
        .map(|(k, v)| format!("{{:measurement {k:?} :value {v}}}"))
        .collect::<Vec<_>>()
        .join("\n");
    let out = PathBuf::from(std::env::var_os("NOMOS_OUTPUT").unwrap());
    std::fs::write(out.join("actor.edn"), format!("[\n{body}\n]\n")).unwrap();
    tasks.shutdown().await;
}
