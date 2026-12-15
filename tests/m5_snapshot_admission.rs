//! Spec 0007 §6, REQ-M5-SNAP-003/006. Exercise the public OpenRaft
//! boundary. The durable snapshot deliberately trails live applied state.
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use homekv::raft::{HomeKvRaftConfig, HomeKvSnapshotData, HomeKvStateMachine, RaftCommand};
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine, Snapshot};
use openraft::{CommittedLeaderId, Entry, EntryPayload, LogId};
use tokio::io::AsyncWriteExt;

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "homekv-snap-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn entry(term: u64, index: u64, value: &[u8]) -> Entry<HomeKvRaftConfig> {
    Entry {
        log_id: LogId::new(CommittedLeaderId::new(term, 1), index),
        payload: EntryPayload::Normal(RaftCommand::Set {
            key: b"k".to_vec(),
            value: value.to_vec(),
        }),
    }
}

async fn build(sm: &mut HomeKvStateMachine) -> Snapshot<HomeKvRaftConfig> {
    sm.get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap()
}

async fn incoming(term: u64, index: u64) -> Snapshot<HomeKvRaftConfig> {
    let mut source = HomeKvStateMachine::default();
    source
        .apply([entry(term, index, b"incoming")])
        .await
        .unwrap();
    build(&mut source).await
}

async fn rejects(snapshot: Snapshot<HomeKvRaftConfig>, limit: usize) {
    let dir = Directory::new();
    let path = dir.0.join("snapshot");
    let mut target = HomeKvStateMachine::open_with_snapshot_receive_limit(&path, limit).unwrap();
    target.apply([entry(2, 5, b"durable")]).await.unwrap();
    let prior = build(&mut target).await;
    let durable = target.view().await;
    let old_bytes = fs::read(&path).unwrap();
    target.apply([entry(2, 6, b"live")]).await.unwrap();
    let live = target.view().await;

    assert!(target
        .install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .is_err());
    assert_eq!(target.view().await, live);
    let still_current = target.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(still_current.meta, prior.meta);
    assert_eq!(still_current.snapshot.into_inner(), old_bytes);
    assert_eq!(target.snapshot_metrics().install_failures, 1);
    assert_eq!(target.snapshot_metrics().installs_succeeded, 0);
    drop(target);
    assert_eq!(fs::read(&path).unwrap(), old_bytes);
    assert_eq!(
        HomeKvStateMachine::open(&path).unwrap().view().await,
        durable
    );
}

#[tokio::test]
async fn older_than_live_even_when_as_new_as_last_snapshot() {
    rejects(incoming(2, 5).await, 1024).await;
}

#[tokio::test]
async fn higher_term_does_not_excuse_a_lower_index() {
    rejects(incoming(3, 4).await, 1024).await;
}

#[tokio::test]
async fn greater_index_cannot_roll_back_the_committed_term() {
    rejects(incoming(1, 7).await, 1024).await;
}

#[tokio::test]
async fn empty_snapshot_cannot_clear_applied_data() {
    rejects(build(&mut HomeKvStateMachine::default()).await, 1024).await;
}

#[tokio::test]
async fn same_index_with_conflicting_identity_is_rejected() {
    rejects(incoming(3, 6).await, 1024).await;
}

#[tokio::test]
async fn same_log_id_with_different_data_is_rejected() {
    rejects(incoming(2, 6).await, 1024).await;
}

#[tokio::test]
async fn direct_install_cannot_bypass_receive_limit() {
    let snap = incoming(2, 7).await;
    let limit = snap.snapshot.len() - 1;
    rejects(snap, limit).await;
}

#[tokio::test]
async fn impossible_envelope_length_is_an_error_not_a_panic() {
    let mut snap = incoming(2, 7).await;
    let mut bytes = snap.snapshot.into_inner();
    bytes[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
    snap.snapshot = Box::new(HomeKvSnapshotData::from(bytes));
    rejects(snap, 1024).await;
}

#[tokio::test]
async fn split_header_rejects_oversize_before_buffering_body() {
    let dir = Directory::new();
    let mut sm =
        HomeKvStateMachine::open_with_snapshot_receive_limit(dir.0.join("snapshot"), 64).unwrap();
    let mut buf = sm.begin_receiving_snapshot().await.unwrap();
    buf.write_all(b"HKVSNAP1").await.unwrap();
    let size = 41u64.to_le_bytes(); // 24 byte header + 41 payload > 64
    buf.write_all(&size[..7]).await.unwrap();
    assert!(buf.write_all(&size[7..]).await.is_err());
    assert_eq!(buf.len(), 15);
    assert_eq!(sm.snapshot_metrics().receive_rejections, 1);
}

#[tokio::test]
async fn newer_snapshot_at_exact_limit_can_be_installed_and_retried() {
    let dir = Directory::new();
    let path = dir.0.join("snapshot");
    let snap = incoming(3, 7).await;
    let bytes = snap.snapshot.into_inner();
    let mut sm = HomeKvStateMachine::open_with_snapshot_receive_limit(&path, bytes.len()).unwrap();
    sm.apply([entry(2, 6, b"live")]).await.unwrap();
    for _ in 0..2 {
        let mut buf = sm.begin_receiving_snapshot().await.unwrap();
        for chunk in bytes.chunks(3) {
            buf.write_all(chunk).await.unwrap();
        }
        sm.install_snapshot(&snap.meta, buf).await.unwrap();
    }
    assert_eq!(sm.get(b"k").await, Some(b"incoming".to_vec()));
    assert_eq!(sm.view().await.last_applied, snap.meta.last_log_id);
    assert_eq!(sm.snapshot_metrics().installs_succeeded, 2);
    assert_eq!(
        HomeKvStateMachine::open(&path).unwrap().view().await,
        sm.view().await
    );
}
