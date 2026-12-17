#[allow(unused_imports)]
use homekv::data_model;
use homekv::placement;

include!("../src/raft.rs");

struct ProbeDir {
    path: PathBuf,
}

impl ProbeDir {
    fn new(label: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "homekv-nomos-snapshot-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create snapshot probe dir");
        Self { path }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn entry(index: u64, key: &[u8], value: &[u8]) -> Entry<HomeKvRaftConfig> {
    Entry {
        log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(RaftCommand::Set {
            key: key.to_vec(),
            value: value.to_vec(),
        }),
    }
}

trait KeyLookup {
    fn get_bytes_slice(&self, key: &[u8]) -> Option<&[u8]>;
}

impl KeyLookup for BTreeMap<Vec<u8>, Vec<u8>> {
    fn get_bytes_slice(&self, key: &[u8]) -> Option<&[u8]> {
        self.get(key).map(|bytes| bytes.as_slice())
    }
}

impl KeyLookup for homekv::data_model::ShardData {
    fn get_bytes_slice(&self, key: &[u8]) -> Option<&[u8]> {
        self.get_bytes(key)
    }
}

fn format_state<D: KeyLookup>(last_applied: Option<LogId<RaftNodeId>>, data: &D) -> String {
    let index = last_applied.map(|id| id.index).unwrap_or(0);
    let value = data
        .get_bytes_slice(b"k")
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        .unwrap_or_else(|| "missing".to_string());
    format!("{index}:{value}")
}

async fn current_snap_state(sm: &mut HomeKvStateMachine) -> String {
    match sm.get_current_snapshot().await {
        Ok(Some(snapshot)) => {
            let bytes = snapshot.snapshot.into_inner();
            match HomeKvStateMachine::cross_check_snapshot(&bytes, &snapshot.meta) {
                Ok(image) => format_state(image.last_applied, &image.data),
                Err(_) => "corrupt".to_string(),
            }
        }
        Ok(None) => "none".to_string(),
        Err(_) => "error".to_string(),
    }
}

fn inject_fault(sm: &HomeKvStateMachine, fault: &str) {
    match fault {
        "none" => {}
        "stage-write" => sm.inject_next_snapshot_stage_write_failure(),
        "before-rename" => sm.inject_next_snapshot_before_rename_failure(),
        "staged-corrupt" => sm.inject_next_snapshot_staged_corruption(),
        "after-rename" => sm.inject_next_snapshot_after_rename_failure(),
        other => panic!("unexpected snapshot fault {other}"),
    }
}

#[tokio::test]
async fn nomos_snapshot_lifecycle() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");

    let mut source = HomeKvStateMachine::default();
    source
        .apply(vec![entry(1, b"k", b"v1"), entry(2, b"k", b"v2")])
        .await
        .expect("apply target source entries");
    let target_snapshot = source
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .expect("build target snapshot");
    let target_meta = target_snapshot.meta;
    let target_bytes = target_snapshot.snapshot.into_inner();
    let target_image = HomeKvStateMachine::cross_check_snapshot(&target_bytes, &target_meta)
        .expect("decode target snapshot");
    let target = format_state(target_image.last_applied, &target_image.data);

    let faults = [
        "none",
        "stage-write",
        "before-rename",
        "staged-corrupt",
        "after-rename",
    ];
    let mut rows = Vec::new();

    for op in ["build", "install"] {
        for fault in faults {
            let dir = ProbeDir::new(&format!("{op}-{fault}"));
            let snap_path = dir.path.join("snapshot.bin");
            let mut sm = HomeKvStateMachine::open(&snap_path).expect("open prior state machine");
            sm.apply(vec![entry(1, b"k", b"v1")])
                .await
                .expect("apply prior entry");
            sm.get_snapshot_builder()
                .await
                .build_snapshot()
                .await
                .expect("build prior snapshot");
            let prior = current_snap_state(&mut sm).await;

            if op == "build" {
                sm.apply(vec![entry(2, b"k", b"v2")])
                    .await
                    .expect("apply target entry for build");
            }

            let before_view = sm.view().await;
            let before_live = format_state(before_view.last_applied, &before_view.data);

            inject_fault(&sm, fault);
            let accepted = match op {
                "build" => sm
                    .get_snapshot_builder()
                    .await
                    .build_snapshot()
                    .await
                    .is_ok(),
                "install" => sm
                    .install_snapshot(
                        &target_meta,
                        Box::new(HomeKvSnapshotData::from(target_bytes.clone())),
                    )
                    .await
                    .is_ok(),
                _ => unreachable!(),
            };

            let live_snap = current_snap_state(&mut sm).await;
            let live_view = sm.view().await;
            let live_applied = format_state(live_view.last_applied, &live_view.data);
            drop(sm);

            let mut reopened = HomeKvStateMachine::open(&snap_path).expect("reopen state machine");
            let reopened_snap = current_snap_state(&mut reopened).await;
            let reopened_view = reopened.view().await;
            let reopened_applied = format_state(reopened_view.last_applied, &reopened_view.data);

            rows.push(format!(
                "{{:op \"{op}\" :fault \"{fault}\" :prior \"{prior}\" :before-live \"{before_live}\" :target \"{target}\" :accepted {accepted} :live-snap \"{live_snap}\" :live-applied \"{live_applied}\" :reopened-snap \"{reopened_snap}\" :reopened-applied \"{reopened_applied}\"}}"
            ));
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("snapshot_lifecycle.edn"), body)
        .expect("write snapshot_lifecycle.edn");
}
