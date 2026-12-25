// Compile the candidate store verbatim with cfg(test) so its private
// one-shot failure hooks are available. No edit to the production module.
use homekv::raft;
include!("../src/raft_storage.rs");

mod observations {
    use super::*;
    use crate::raft::RaftCommand;
    use openraft::storage::RaftLogStorageExt;
    use openraft::{CommittedLeaderId, EntryPayload};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn entries(last: u64) -> Vec<Entry<HomeKvRaftConfig>> {
        (1..=last)
            .map(|index| Entry {
                log_id: LogId::new(CommittedLeaderId::new(1, 1), index),
                payload: EntryPayload::Normal(RaftCommand::Set {
                    key: vec![index as u8],
                    value: vec![index as u8, 42],
                }),
            })
            .collect()
    }

    fn encode(entries: &[Entry<HomeKvRaftConfig>]) -> String {
        format!("{:02x?}", bincode::serialize(entries).unwrap())
    }

    async fn observe(fault: &str, width: u64) -> String {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("nomos-wal-{}-{nonce}", std::process::id()));
        let mut store = HomeKvRaftLogStore::open(&dir).unwrap();
        let prior = encode(&entries(1));
        let proposed = encode(&entries(1 + width));
        store.blocking_append(entries(1)).await.unwrap();
        let before = encode(&store.try_get_log_entries(..).await.unwrap());
        match fault {
            "write" => store.inject_next_wal_write_failure(),
            "sync" => store.inject_next_wal_sync_failure(),
            "metadata" => store.inject_next_persist_failure(),
            "none" => {}
            _ => unreachable!(),
        }
        let suffix = entries(1 + width).split_off(1);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let batcher = store.batcher.clone();
        let accepted = store
            .submit_append_async(
                suffix,
                Some(Box::new(move |result| {
                    let tail = batcher.queue.lock().unwrap().pipeline_last_index;
                    tx.send(result.is_err() && tail.is_some_and(|index| index > 1))
                        .unwrap();
                })),
            )
            .await
            .is_ok();
        let failed_tail_visible = rx.await.unwrap();
        let live = encode(&store.try_get_log_entries(..).await.unwrap());
        drop(store);

        let mut recovered = HomeKvRaftLogStore::open(&dir).unwrap();
        let reopened = encode(&recovered.try_get_log_entries(..).await.unwrap());
        drop(recovered);
        fs::remove_dir_all(dir).unwrap();
        format!(
            "{{:fault {fault:?} :width {width} :prior {prior:?} :proposed {proposed:?}
                  :accepted {accepted} :failed-tail-visible {failed_tail_visible}
                  :before {before:?} :live {live:?} :reopened {reopened:?}}}"
        )
    }

    #[tokio::test]
    async fn nomos_wal() {
        let mut rows = Vec::new();
        for fault in ["none", "write", "sync", "metadata"] {
            for width in [1, 3] {
                rows.push(observe(fault, width).await);
            }
        }
        let out = PathBuf::from(std::env::var_os("NOMOS_OUTPUT").unwrap());
        fs::write(out.join("wal.edn"), format!("[\n{}\n]\n", rows.join("\n"))).unwrap();
    }
}
