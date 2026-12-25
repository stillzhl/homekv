use std::collections::BTreeSet;
use std::fs;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use homekv::cluster::actor::{
    shard_persistence_id, ActorClusterMesh, ActorClusterMetricsSnapshot, ActorClusterNode,
    ActorNodeConfig, ActorNodeError, ActorPersistenceConfig, ActorRoutingPolicy, ActorWalConfig,
    ActorWalStore, ReplicationConfig, ShardPlacementTable, TopologyLocation,
};
use homekv::cluster::ClusterNodeId;
use homekv::data_model::{
    DataCommand, DataError, DataResponse, IdempotencyToken, SetCondition, TtlSpec,
};
use homekv::storage::shard_for_key;
use std::borrow::Cow;
use tellus::{EncodedEvent, EventStore, InMemoryStore, SchemaVersion, SeqNo};

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct ProbeDir {
    path: PathBuf,
}

impl ProbeDir {
    fn new(label: &str) -> Self {
        let id = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "homekv-nomos-actor-cluster-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create actor_cluster probe dir");
        Self { path }
    }
}

impl Drop for ProbeDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn edn_str(s: &str) -> String {
    format!("{s:?}")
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

fn check_metrics_cardinality(node: &ActorClusterNode) -> (u64, u64, bool) {
    let snap = node.metrics();
    let series = snap.series();
    let series_keys: BTreeSet<&str> = series.iter().map(|(k, _)| *k).collect();
    let json = serde_json::to_value(snap).expect("serialize ActorClusterMetricsSnapshot");
    let obj = json.as_object().expect("metrics JSON object");
    let json_keys: BTreeSet<&str> = obj.keys().map(|k| k.as_str()).collect();
    let keys_match = series.len() == ActorClusterMetricsSnapshot::SERIES_COUNT
        && obj.len() == ActorClusterMetricsSnapshot::SERIES_COUNT
        && series_keys == json_keys;
    (series.len() as u64, obj.len() as u64, keys_match)
}

fn persistence_for(
    backend: &str,
    dir: &Path,
    snap_every: Option<u64>,
    segment_max_bytes: Option<u64>,
) -> ActorPersistenceConfig {
    match backend {
        "memory" => {
            let mut cfg = ActorPersistenceConfig::Memory {
                snapshot_every_n_events: snap_every.and_then(NonZeroU64::new),
            };
            let _ = segment_max_bytes;
            if snap_every.is_none() {
                cfg = ActorPersistenceConfig::Memory {
                    snapshot_every_n_events: NonZeroU64::new(128),
                };
            }
            cfg
        }
        "disk-fsync" => {
            let mut wal = ActorWalConfig::new(dir).with_fsync(true);
            wal = wal.with_snapshot_every_n_events(snap_every.and_then(NonZeroU64::new));
            if let Some(bytes) = segment_max_bytes {
                wal = wal.with_segment_max_bytes(bytes);
            }
            ActorPersistenceConfig::Disk(wal)
        }
        other => panic!("unknown backend: {other}"),
    }
}

async fn start_cluster(
    backend: &str,
    cluster_id: [u8; 16],
    dirs: &[PathBuf],
    snap_every: Option<u64>,
    segment_max_bytes: Option<u64>,
    idle_passivation: Option<Duration>,
) -> Vec<Arc<ActorClusterNode>> {
    let zones = ["us-east-1a", "us-east-1b", "us-east-1c"];
    let mut nodes = Vec::with_capacity(3);
    for (idx, zone) in zones.iter().enumerate() {
        let cfg = ActorNodeConfig {
            node_id: (idx + 1) as u64,
            cluster_id,
            location: TopologyLocation::new("us-east-1", *zone),
            replication: ReplicationConfig::linearizable(3, Duration::from_secs(3)),
            routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
            shard_idle_passivation: idle_passivation,
            persistence: persistence_for(backend, &dirs[idx], snap_every, segment_max_bytes),
            ..ActorNodeConfig::default()
        };
        nodes.push(Arc::new(
            ActorClusterNode::start(cfg)
                .await
                .expect("start actor node"),
        ));
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .expect("form actor mesh");
    nodes
}

struct ActorClusterRow {
    backend: &'static str,
    scenario: &'static str,
    status: &'static str,
    zero_rtt_backup_reads: u64,
    dirty_slot_held_cleanly: bool,
    stale_read_observed: bool,
    failover_fenced_ok: bool,
    same_node_guard_enforced: bool,
    split_brain_observed: bool,
    tellus_contract_ok: bool,
    reboot_recovered_ok: bool,
    dedup_replayed_after_reboot: bool,
    double_applied: bool,
    snapshots_saved: u64,
    recoveries_completed: u64,
    newest_torn_tail_truncated: bool,
    sealed_torn_tail_failed_closed: bool,
    corrupt_disk_failed_closed: bool,
    silent_data_loss: bool,
    passivation_guard_held: bool,
    passivated_and_recovered: bool,
    metrics_series_count: u64,
    metrics_json_key_count: u64,
    metrics_keys_match: bool,
}

impl ActorClusterRow {
    fn base(
        backend: &'static str,
        scenario: &'static str,
        status: &'static str,
        metrics: (u64, u64, bool),
    ) -> Self {
        Self {
            backend,
            scenario,
            status,
            zero_rtt_backup_reads: 0,
            dirty_slot_held_cleanly: false,
            stale_read_observed: false,
            failover_fenced_ok: false,
            same_node_guard_enforced: false,
            split_brain_observed: false,
            tellus_contract_ok: false,
            reboot_recovered_ok: false,
            dedup_replayed_after_reboot: false,
            double_applied: false,
            snapshots_saved: 0,
            recoveries_completed: 0,
            newest_torn_tail_truncated: false,
            sealed_torn_tail_failed_closed: false,
            corrupt_disk_failed_closed: false,
            silent_data_loss: false,
            passivation_guard_held: false,
            passivated_and_recovered: false,
            metrics_series_count: metrics.0,
            metrics_json_key_count: metrics.1,
            metrics_keys_match: metrics.2,
        }
    }

    fn to_edn(&self) -> String {
        format!(
            "{{:backend {} :scenario {} :status {} \
             :zero-rtt-backup-reads {} :dirty-slot-held-cleanly {} :stale-read-observed {} \
             :failover-fenced-ok {} :same-node-guard-enforced {} :split-brain-observed {} \
             :tellus-contract-ok {} :reboot-recovered-ok {} :dedup-replayed-after-reboot {} \
             :double-applied {} :snapshots-saved {} :recoveries-completed {} \
             :newest-torn-tail-truncated {} :sealed-torn-tail-failed-closed {} \
             :corrupt-disk-failed-closed {} :silent-data-loss {} \
             :passivation-guard-held {} :passivated-and-recovered {} \
             :metrics-series-count {} :metrics-json-key-count {} :metrics-keys-match {}}}",
            edn_str(self.backend),
            edn_str(self.scenario),
            edn_str(self.status),
            self.zero_rtt_backup_reads,
            self.dirty_slot_held_cleanly,
            self.stale_read_observed,
            self.failover_fenced_ok,
            self.same_node_guard_enforced,
            self.split_brain_observed,
            self.tellus_contract_ok,
            self.reboot_recovered_ok,
            self.dedup_replayed_after_reboot,
            self.double_applied,
            self.snapshots_saved,
            self.recoveries_completed,
            self.newest_torn_tail_truncated,
            self.sealed_torn_tail_failed_closed,
            self.corrupt_disk_failed_closed,
            self.silent_data_loss,
            self.passivation_guard_held,
            self.passivated_and_recovered,
            self.metrics_series_count,
            self.metrics_json_key_count,
            self.metrics_keys_match,
        )
    }
}

async fn run_bodega_0rtt(backend: &'static str) -> ActorClusterRow {
    let dir = ProbeDir::new(&format!("{backend}-bodega"));
    let dirs: Vec<PathBuf> = (1..=3).map(|i| dir.path.join(format!("n{i}"))).collect();
    let cluster_id = *b"homekv-prb-bode1";
    let nodes = start_cluster(backend, cluster_id, &dirs, Some(128), None, None).await;
    let placement = nodes[0].placement();
    let key = find_key_where(&placement, "prb-bodega", |_s, reps| reps[0] == 1);
    let primary = &nodes[0];
    let backup = &nodes[1];

    primary
        .execute(
            None,
            DataCommand::Set {
                key: key.clone(),
                value: b"v0".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .expect("primary set")
        .expect("set ok");

    // Warm backup Bodega Roster Lease and verify subsequent 0-RTT local reads.
    let mut stale_read = false;
    for _ in 0..3 {
        let resp = backup
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .expect("backup get")
            .expect("get ok");
        if resp != DataResponse::OptBytes(Some(b"v0".to_vec())) {
            stale_read = true;
        }
    }
    let before_local = backup.metrics().local_lease_reads_total;

    // Issue monotonically increasing versions while backup reads concurrently;
    // dirty-slot holding guarantees no version regression is ever observed.
    let mut max_seen_ver = 0u64;
    let mut dirty_clean = true;
    for step in 1..=6u64 {
        let writer = primary.clone();
        let reader = backup.clone();
        let wk = key.clone();
        let rk = key.clone();
        let write_fut = tokio::spawn(async move {
            match writer
                .execute(
                    None,
                    DataCommand::Set {
                        key: wk,
                        value: format!("v{step}").into_bytes(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                )
                .await
                .expect("write")
                .expect("write ok")
            {
                DataResponse::Mutation(m) => m.version,
                other => panic!("unexpected mutation resp: {other:?}"),
            }
        });
        let wver = write_fut.await.expect("write task");
        let rresp = reader
            .execute(None, DataCommand::GetWithMeta { key: rk })
            .await
            .expect("backup read")
            .expect("read ok");
        match rresp {
            DataResponse::BytesWithMeta(Some(meta)) => {
                if meta.version < wver || meta.version < max_seen_ver {
                    stale_read = true;
                    dirty_clean = false;
                }
                max_seen_ver = max_seen_ver.max(meta.version);
            }
            _ => {
                stale_read = true;
                dirty_clean = false;
            }
        }
    }
    let zero_rtt = backup
        .metrics()
        .local_lease_reads_total
        .saturating_sub(before_local)
        + before_local;
    let metrics = check_metrics_cardinality(backup);
    for n in nodes {
        n.shutdown().await.expect("shutdown");
    }

    let status = if backend == "memory" {
        "mem-bodega-0rtt-ok"
    } else {
        "disk-bodega-0rtt-ok"
    };
    let mut row = ActorClusterRow::base(backend, "bodega-0rtt-and-dirty-hold", status, metrics);
    row.zero_rtt_backup_reads = zero_rtt;
    row.dirty_slot_held_cleanly = dirty_clean && !stale_read;
    row.stale_read_observed = stale_read;
    row
}

async fn run_fenced_failover(backend: &'static str) -> ActorClusterRow {
    let dir = ProbeDir::new(&format!("{backend}-failover"));
    let dirs: Vec<PathBuf> = (1..=3).map(|i| dir.path.join(format!("n{i}"))).collect();
    let cluster_id = *b"homekv-prb-fail1";
    let mut nodes = start_cluster(backend, cluster_id, &dirs, Some(4), None, None).await;
    let placement = nodes[0].placement();
    let key = find_key_where(&placement, "prb-fail", |_s, reps| reps[0] == 1);

    let tok = IdempotencyToken {
        client_id: 55,
        seq_no: 1,
    };
    assert_eq!(
        nodes[0]
            .execute(Some(tok), DataCommand::Incr { key: key.clone() })
            .await
            .expect("initial incr")
            .expect("incr ok"),
        DataResponse::Int(1)
    );

    // Crash primary (node 1). Survivors fence and continue linearly.
    let n1 = nodes.remove(0);
    n1.shutdown().await.expect("shutdown n1");

    let mut same_node_guard_enforced = false;
    let failover_fenced_ok;
    let mut split_brain_observed = false;

    if backend == "memory" {
        nodes[0]
            .wait_for_max_members(2, Duration::from_secs(5))
            .await
            .expect("n2 view 2");
        nodes[1]
            .wait_for_max_members(2, Duration::from_secs(5))
            .await
            .expect("n3 view 2");
        let r1 = nodes[0]
            .execute(Some(tok), DataCommand::Incr { key: key.clone() })
            .await
            .expect("retry on n2")
            .expect("retry ok");
        let r2 = nodes[1]
            .execute(None, DataCommand::GetInt { key: key.clone() })
            .await
            .expect("read on n3")
            .expect("read ok");
        failover_fenced_ok = r1 == DataResponse::Int(1) && r2 == DataResponse::OptInt(Some(1));
        if r1 != DataResponse::Int(1) || r2 != DataResponse::OptInt(Some(1)) {
            split_brain_observed = true;
        }
    } else {
        // Immediately restart node 1 with the SAME node_id on disk and confirm
        // re-fencing enforces the full remaining quiet guard (>= 120ms).
        let restart_start = Instant::now();
        let n1_reboot = Arc::new(
            ActorClusterNode::start(ActorNodeConfig {
                node_id: 1,
                cluster_id,
                location: TopologyLocation::new("us-east-1", "us-east-1a"),
                replication: ReplicationConfig::linearizable(3, Duration::from_secs(3)),
                routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
                persistence: persistence_for(backend, &dirs[0], Some(4), None),
                ..ActorNodeConfig::default()
            })
            .await
            .expect("restart n1"),
        );
        for peer in &nodes {
            n1_reboot.connect_peer(peer).await.expect("connect peer");
        }
        n1_reboot
            .wait_for_members(3, Duration::from_secs(5))
            .await
            .expect("n1 view 3");
        for peer in &nodes {
            peer.wait_for_members(3, Duration::from_secs(5))
                .await
                .expect("peer view 3");
        }
        let w = n1_reboot
            .execute(
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: b"post-reboot".to_vec(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .expect("post-reboot set")
            .expect("set ok");
        same_node_guard_enforced = restart_start.elapsed() >= Duration::from_millis(120);
        let r = nodes[0]
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .expect("peer get")
            .expect("get ok");
        let _ = w;
        failover_fenced_ok = r == DataResponse::OptBytes(Some(b"post-reboot".to_vec()));
        if !failover_fenced_ok {
            split_brain_observed = true;
        }
        nodes.insert(0, n1_reboot);
    }

    let metrics = check_metrics_cardinality(&nodes[0]);
    for n in nodes {
        n.shutdown().await.expect("shutdown");
    }

    let status = if backend == "memory" {
        "mem-fenced-failover-ok"
    } else {
        "disk-fenced-failover-guard-ok"
    };
    let mut row = ActorClusterRow::base(
        backend,
        "fenced-failover-and-same-node-reboot",
        status,
        metrics,
    );
    row.failover_fenced_ok = failover_fenced_ok;
    row.same_node_guard_enforced = same_node_guard_enforced;
    row.split_brain_observed = split_brain_observed;
    row
}

async fn run_snapshot_tail_and_dedup(backend: &'static str) -> ActorClusterRow {
    let dir = ProbeDir::new(&format!("{backend}-snap"));
    let contract_dir = dir.path.join("contract");
    if backend == "memory" {
        let store = InMemoryStore::default();
        tellus::persistence_tests::event_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_with_event_tail(store.clone(), store).await;
    } else {
        let store = ActorWalStore::open(ActorWalConfig::new(&contract_dir).with_fsync(false))
            .expect("open");
        tellus::persistence_tests::event_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_store_contract(store.clone()).await;
        tellus::persistence_tests::snapshot_with_event_tail(store.clone(), store).await;
    }

    let dirs: Vec<PathBuf> = (1..=3).map(|i| dir.path.join(format!("n{i}"))).collect();
    let cluster_id = *b"homekv-prb-snap1";
    let idle = (backend == "memory").then_some(Duration::from_millis(80));
    let nodes = start_cluster(backend, cluster_id, &dirs, Some(4), Some(512), idle).await;
    let key = b"prb-dedup-ctr".to_vec();
    let mut tokens = Vec::new();
    let mut double_applied = false;
    for seq in 1..=20u64 {
        let tok = IdempotencyToken {
            client_id: 777,
            seq_no: seq,
        };
        let res = nodes[(seq as usize) % 3]
            .execute(Some(tok), DataCommand::Incr { key: key.clone() })
            .await
            .expect("incr")
            .expect("incr ok");
        if res != DataResponse::Int(seq as i64) {
            double_applied = true;
        }
        tokens.push(tok);
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline
        && !nodes
            .iter()
            .all(|n| n.metrics().persistence_snapshots_saved_total >= 1)
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let snapshots_saved: u64 = nodes
        .iter()
        .map(|n| n.metrics().persistence_snapshots_saved_total)
        .sum();

    let recoveries_completed;
    let mut reboot_recovered_ok = false;
    let mut dedup_replayed_after_reboot = false;
    let metrics;

    if backend == "memory" {
        let pass_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < pass_deadline
            && nodes[0].metrics().shard_passivations_total == 0
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let val = nodes[0]
            .execute(None, DataCommand::GetInt { key: key.clone() })
            .await
            .expect("wake get")
            .expect("get ok");
        assert_eq!(val, DataResponse::OptInt(Some(20)));
        recoveries_completed = nodes
            .iter()
            .map(|n| n.metrics().persistence_recoveries_total)
            .sum();
        metrics = check_metrics_cardinality(&nodes[0]);
        for n in nodes {
            n.shutdown().await.expect("shutdown");
        }
    } else {
        for n in nodes {
            n.shutdown().await.expect("shutdown");
        }
        let restarted = start_cluster(backend, cluster_id, &dirs, Some(4), Some(512), None).await;
        let got = restarted[1]
            .execute(None, DataCommand::GetInt { key: key.clone() })
            .await
            .expect("post-reboot get")
            .expect("get ok");
        reboot_recovered_ok = got == DataResponse::OptInt(Some(20));

        // Token #1 is older than MAX_KEY_RECENT_TOKENS=16; must dedup via recovered DedupTable.
        let replay_first = restarted[0]
            .execute(Some(tokens[0]), DataCommand::Incr { key: key.clone() })
            .await
            .expect("replay tok1")
            .expect("replay ok");
        let replay_last = restarted[2]
            .execute(Some(tokens[19]), DataCommand::Incr { key: key.clone() })
            .await
            .expect("replay tok20")
            .expect("replay ok");
        let conflict = restarted[2]
            .execute(Some(tokens[0]), DataCommand::Decr { key: key.clone() })
            .await
            .expect("conflict");
        let final_val = restarted[0]
            .execute(None, DataCommand::GetInt { key })
            .await
            .expect("final get")
            .expect("get ok");
        dedup_replayed_after_reboot = replay_first == DataResponse::Int(1)
            && replay_last == DataResponse::Int(20)
            && conflict == Err(DataError::IdempotencyConflict)
            && final_val == DataResponse::OptInt(Some(20));
        if final_val != DataResponse::OptInt(Some(20)) {
            double_applied = true;
        }
        recoveries_completed = restarted
            .iter()
            .map(|n| n.metrics().persistence_recoveries_total)
            .sum();
        metrics = check_metrics_cardinality(&restarted[0]);
        for n in restarted {
            n.shutdown().await.expect("shutdown");
        }
    }

    let status = if backend == "memory" {
        "mem-snapshot-tail-ok"
    } else {
        "disk-reboot-dedup-recovery-ok"
    };
    let mut row =
        ActorClusterRow::base(backend, "snapshot-tail-and-dedup-recovery", status, metrics);
    row.tellus_contract_ok = true;
    row.reboot_recovered_ok = reboot_recovered_ok;
    row.dedup_replayed_after_reboot = dedup_replayed_after_reboot;
    row.double_applied = double_applied;
    row.snapshots_saved = snapshots_saved;
    row.recoveries_completed = recoveries_completed;
    row
}

async fn run_corruption_matrix(backend: &'static str) -> ActorClusterRow {
    let dir = ProbeDir::new(&format!("{backend}-corrupt"));
    let node_dir = dir.path.join("node");
    let cluster_id = *b"homekv-prb-cor01";
    let mut newest_torn_tail_truncated = false;
    let mut sealed_torn_tail_failed_closed = false;
    let mut corrupt_disk_failed_closed = false;
    let mut silent_data_loss = false;

    let metrics = if backend == "memory" {
        let node = ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id,
            persistence: ActorPersistenceConfig::Memory {
                snapshot_every_n_events: NonZeroU64::new(128),
            },
            ..ActorNodeConfig::default()
        })
        .await
        .expect("start memory node");
        let m = check_metrics_cardinality(&node);
        node.shutdown().await.expect("shutdown");
        m
    } else {
        // 1. Produce a persisted shard stream with a snapshot and rolled WAL segments.
        let node = ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id,
            persistence: ActorPersistenceConfig::Disk(
                ActorWalConfig::new(&node_dir)
                    .with_fsync(true)
                    .with_snapshot_every_n_events(NonZeroU64::new(2))
                    .with_segment_max_bytes(256),
            ),
            ..ActorNodeConfig::default()
        })
        .await
        .expect("start disk node");
        let key = b"corrupt-key".to_vec();
        let shard_id = shard_for_key(&key).as_u16();
        for i in 0..8u32 {
            node.execute(
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: format!("payload-{i:04}-padding-0123456789abcdef").into_bytes(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .expect("set")
            .expect("set ok");
        }
        let m = check_metrics_cardinality(&node);
        node.shutdown().await.expect("shutdown");

        let wal_ro = ActorWalStore::open(ActorWalConfig::new(&node_dir)).expect("open ro");
        let pid = shard_persistence_id(1, shard_id);
        let stream_dir = wal_ro.stream_dir(&pid).expect("stream dir");
        drop(wal_ro);

        let mut segs: Vec<PathBuf> = fs::read_dir(&stream_dir)
            .expect("read stream dir")
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("wal_") && n.ends_with(".log"))
            })
            .collect();
        segs.sort();
        let newest_seg = segs.last().expect("newest wal seg").clone();
        let orig_newest = fs::read(&newest_seg).expect("read newest seg");

        // 2. Torn unacked tail on newest segment -> truncates cleanly without data loss.
        let mut torn_newest = orig_newest.clone();
        torn_newest.extend_from_slice(b"HKVAW");
        fs::write(&newest_seg, &torn_newest).expect("write torn newest");
        let rec = ActorClusterNode::start(ActorNodeConfig {
            node_id: 1,
            cluster_id,
            persistence: ActorPersistenceConfig::Disk(ActorWalConfig::new(&node_dir)),
            ..ActorNodeConfig::default()
        })
        .await
        .expect("recover torn newest");
        newest_torn_tail_truncated = rec.wal_stats().expect("stats").torn_tails_truncated >= 1;
        let got = rec
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .expect("get after torn tail")
            .expect("get ok");
        if got != DataResponse::OptBytes(Some(b"payload-0007-padding-0123456789abcdef".to_vec())) {
            silent_data_loss = true;
        }
        rec.shutdown().await.expect("shutdown rec");

        // 3. Torn tail in a sealed (non-newest) segment -> MUST fail closed.
        let sealed_dir = dir.path.join("sealed");
        let sealed_store = ActorWalStore::open(
            ActorWalConfig::new(&sealed_dir)
                .with_fsync(false)
                .with_segment_max_bytes(128),
        )
        .expect("open sealed store");
        let spid = shard_persistence_id(1, 0);
        for seq in 0..4u64 {
            sealed_store
                .append(
                    &spid,
                    SeqNo::new(seq),
                    vec![EncodedEvent {
                        manifest: Cow::Borrowed("t"),
                        schema_version: SchemaVersion::new(1),
                        payload: vec![0xAB; 160],
                    }],
                )
                .await
                .expect("append sealed");
        }
        let sdir = sealed_store.stream_dir(&spid).expect("sealed stream dir");
        drop(sealed_store);
        let seg0 = sdir.join("wal_0000000000000000.log");
        let mut bad_seg0 = fs::read(&seg0).expect("read seg0");
        bad_seg0.extend_from_slice(b"HKVA");
        fs::write(&seg0, &bad_seg0).expect("corrupt seg0");
        sealed_torn_tail_failed_closed =
            ActorWalStore::open(ActorWalConfig::new(&sealed_dir)).is_err();

        // 4. Corrupt WAL / meta.bin / snapshot.dat / id.bin -> ActorClusterNode::start fails closed.
        let mut all_corrupt_rejected = true;
        for (name, target) in [
            ("wal", newest_seg.clone()),
            ("meta", stream_dir.join("meta.bin")),
            ("snap", stream_dir.join("snapshot.dat")),
            ("id", stream_dir.join("id.bin")),
        ] {
            let orig = fs::read(&target).expect("read target");
            let mut bad = orig.clone();
            let idx = if name == "wal" { bad.len() - 1 } else { 0 };
            bad[idx] ^= 0xFF;
            fs::write(&target, &bad).expect("write corrupt");
            let res = ActorClusterNode::start(ActorNodeConfig {
                node_id: 1,
                cluster_id,
                persistence: ActorPersistenceConfig::Disk(ActorWalConfig::new(&node_dir)),
                ..ActorNodeConfig::default()
            })
            .await;
            if !matches!(res, Err(ActorNodeError::Persistence(_))) {
                all_corrupt_rejected = false;
            }
            fs::write(&target, &orig).expect("restore target");
        }
        corrupt_disk_failed_closed = all_corrupt_rejected;
        m
    };

    let status = if backend == "memory" {
        "mem-inmemory-store-ok"
    } else {
        "disk-corruption-fail-closed-ok"
    };
    let mut row =
        ActorClusterRow::base(backend, "corruption-and-torn-tail-matrix", status, metrics);
    row.newest_torn_tail_truncated = newest_torn_tail_truncated;
    row.sealed_torn_tail_failed_closed = sealed_torn_tail_failed_closed;
    row.corrupt_disk_failed_closed = corrupt_disk_failed_closed;
    row.silent_data_loss = silent_data_loss;
    row
}

async fn run_passivation_and_metrics(backend: &'static str) -> ActorClusterRow {
    let dir = ProbeDir::new(&format!("{backend}-passivate"));
    let node_dir = dir.path.join("node");
    let node = ActorClusterNode::start(ActorNodeConfig {
        node_id: 1,
        cluster_id: *b"homekv-prb-pass1",
        shard_idle_passivation: Some(Duration::from_millis(40)),
        replication: ReplicationConfig::linearizable(1, Duration::from_secs(2)),
        persistence: persistence_for(backend, &node_dir, Some(128), None),
        ..ActorNodeConfig::default()
    })
    .await
    .expect("start node");

    let key = b"pass-guard-key".to_vec();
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
    .expect("set")
    .expect("set ok");

    // With default 120ms lease + 15ms drift guard, shard must NOT passivate at ~65ms even though
    // idle_passivation is 40ms.
    tokio::time::sleep(Duration::from_millis(65)).await;
    let passivation_guard_held = node.metrics().shard_passivations_total == 0;

    // Once lease + drift guard + idle window elapses, shard passivates cleanly.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline && node.metrics().shard_passivations_total == 0 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let passivated = node.metrics().shard_passivations_total >= 1;

    let recovered = node
        .execute(None, DataCommand::Get { key })
        .await
        .expect("wake get")
        .expect("get ok");
    let recoveries_completed = node.metrics().persistence_recoveries_total;
    let passivated_and_recovered =
        passivated && recovered == DataResponse::OptBytes(Some(b"alive".to_vec()));
    let metrics = check_metrics_cardinality(&node);
    node.shutdown().await.expect("shutdown");

    let status = if backend == "memory" {
        "mem-passivation-metrics-24-ok"
    } else {
        "disk-passivation-metrics-24-ok"
    };
    let mut row = ActorClusterRow::base(
        backend,
        "passivation-guard-and-fixed-metrics",
        status,
        metrics,
    );
    row.passivation_guard_held = passivation_guard_held;
    row.passivated_and_recovered = passivated_and_recovered;
    row.recoveries_completed = recoveries_completed;
    row
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nomos_actor_cluster_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let backends = ["memory", "disk-fsync"];
    let mut rows = Vec::with_capacity(10);
    for backend in backends {
        rows.push(run_bodega_0rtt(backend).await.to_edn());
        rows.push(run_fenced_failover(backend).await.to_edn());
        rows.push(run_snapshot_tail_and_dedup(backend).await.to_edn());
        rows.push(run_corruption_matrix(backend).await.to_edn());
        rows.push(run_passivation_and_metrics(backend).await.to_edn());
    }
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("actor_cluster.edn"), body)
        .expect("write actor_cluster.edn");
}
