// This file is compiled as a temporary integration test. Reuse the existing
// real three-voter cluster, transports and client handler. No mock outcomes.
include!("m3_replicated_serving.rs");

use homekv::raft::RaftCommand;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId, RaftLogReader};

fn emit(name: &str, rows: Vec<String>) {
    let root = std::path::PathBuf::from(std::env::var_os("NOMOS_OUTPUT").unwrap());
    fs::write(
        root.join(format!("{name}.edn")),
        format!("[\n{}\n]\n", rows.join("\n")),
    )
    .unwrap();
}

fn ids(members: &[u64]) -> String {
    format!(
        "#{{{}}}",
        members
            .iter()
            .map(u64::to_string)
            .collect::<Vec<_>>()
            .join(" ")
    )
}

async fn pair(leader_target: bool, count: usize, correct: bool) -> String {
    let cluster = Cluster::start().await;
    let leader = cluster.leader().await;
    let target = if leader_target {
        leader
    } else {
        leader % 3 + 1
    };
    let peers = [target, target % 3 + 1, (target + 1) % 3 + 1];
    for &peer in &peers[count..] {
        cluster.links.partition_bidirectional(target, peer);
    }
    let key = b"nomos-key".to_vec();
    let shard = shard_for_key(&key).as_u16();
    let route = if correct { shard } else { (shard + 1) % 1024 };
    let sm = &cluster.state_machines[&target];
    let handler =
        ReplicatedShardRequestHandler::new(cluster.nodes[&target].clone(), sm.clone(), shard, 8);
    let timeout = Duration::from_secs(2);
    let write = tokio::time::timeout(
        timeout,
        handler.handle(request(
            1,
            route,
            RequestBody::Set {
                key: key.clone(),
                value: b"committed".to_vec(),
            },
        )),
    )
    .await
    .ok();
    let view = sm.view().await;
    let applied = String::from_utf8(view.data.get(&key).cloned().unwrap_or_default()).unwrap();
    let read = tokio::time::timeout(
        timeout,
        handler.handle(request(2, route, RequestBody::Get { key: key.clone() })),
    )
    .await
    .ok();
    let read_value =
        String::from_utf8(read.as_ref().map(|r| r.body.clone()).unwrap_or_default()).unwrap();
    let write_status = write.map(|r| r.status);
    let read_status = read.map(|r| r.status);
    for raft in cluster.nodes.values() {
        raft.shutdown().await.unwrap();
    }
    // Reopen only after shutdown. This observes persistence, not the instant of fsync.
    let mut logged = Vec::new();
    for id in 1..=3 {
        let mut store =
            HomeKvRaftLogStore::open(cluster.root.join(format!("node-{id}.raft"))).unwrap();
        let entries = store.try_get_log_entries(..).await.unwrap();
        if entries.iter().any(|e| {
            Some(e.log_id) == view.last_applied
                && matches!(&e.payload, EntryPayload::Normal(RaftCommand::Set {key: k, value})
                     if k == &key && value == b"committed")
        }) {
            logged.push(id);
        }
    }
    fs::remove_dir_all(cluster.root).unwrap();
    format!(
        "{{:leader-target {leader_target} :reachable-count {count} :correct-shard {correct}
              :target {target} :leader {leader} :reachable {} :logged {} :ack {}
              :read-served {} :read-value {read_value:?} :applied-value {applied:?}
              :write-wrong-shard {} :read-wrong-shard {}}}",
        ids(&peers[..count]),
        ids(&logged),
        write_status == Some(Status::Ok),
        matches!(read_status, Some(Status::Ok | Status::NotFound)),
        write_status == Some(Status::WrongShard),
        read_status == Some(Status::WrongShard)
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nomos_requests() {
    let mut rows = Vec::new();
    for leader in [true, false] {
        for count in [3, 2, 1] {
            for correct in [true, false] {
                rows.push(pair(leader, count, correct).await);
            }
        }
    }
    emit("requests", rows);
}

fn change(term: u64, index: u64, value: u8) -> Entry<HomeKvRaftConfig> {
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(term, 1), index),
        payload: EntryPayload::Normal(RaftCommand::Set {
            key: vec![1],
            value: vec![value],
        }),
    }
}

async fn install(term: u64, index: u64, same: bool, valid: bool, fits: bool) -> String {
    let root = unique_test_dir();
    let path = root.join("snapshot");
    let mut source = HomeKvStateMachine::default();
    if term == 2 && index == 6 && same {
        source.apply([change(2, 5, 5)]).await.unwrap();
    }
    source
        .apply([change(term, index, if same { 6 } else { 7 })])
        .await
        .unwrap();
    let proposed = source.view().await;
    let mut snap = source
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    if !valid {
        snap.meta.last_log_id = None;
    }
    let limit = snap.snapshot.len() - usize::from(!fits);
    let mut target = HomeKvStateMachine::open_with_snapshot_receive_limit(&path, limit).unwrap();
    target.apply([change(2, 5, 5)]).await.unwrap();
    let prior = target
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap();
    let previous = target.view().await;
    target.apply([change(2, 6, 6)]).await.unwrap();
    let live = target.view().await;
    let installed = target
        .install_snapshot(&snap.meta, snap.snapshot)
        .await
        .is_ok();
    let after = target.view().await;
    let pointer = target.get_current_snapshot().await.unwrap().unwrap();
    let unchanged =
        pointer.meta == prior.meta && pointer.snapshot.into_inner() == prior.snapshot.into_inner();
    drop(target);
    let reopened = HomeKvStateMachine::open(&path).unwrap().view().await;
    fs::remove_dir_all(root).unwrap();
    format!(
        "{{:term {term} :index {index} :same-value {same} :matching-meta {valid} :fits {fits}
              :live \"{live:?}\" :previous \"{previous:?}\" :proposed \"{proposed:?}\"
              :after \"{after:?}\" :reopened \"{reopened:?}\"
              :installed {installed} :pointer-unchanged {unchanged}}}"
    )
}

#[tokio::test]
async fn nomos_snapshot() {
    let mut rows = Vec::new();
    for term in 1..=3 {
        for index in 5..=7 {
            for same in [false, true] {
                for valid in [true, false] {
                    for fits in [true, false] {
                        rows.push(install(term, index, same, valid, fits).await);
                    }
                }
            }
        }
    }
    emit("snapshot", rows);
}
