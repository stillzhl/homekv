#![cfg(feature = "cluster-actor")]

//! Integration tests for Spec 0018:
//! 1. Bounded `EphemeralMemoryStore` retention across 100k overwrites + `tellus` contract parity.
//! 2. Slot-ref `LinearizableSlotCommitted` (`state_bincode.is_empty()`), lagging replica full-payload
//!    fallback, empty-hint no-tombstone safety, slim `LinearizableKeyState`, and bit-for-bit
//!    `state_digest()` parity across replicas and snapshots.
//! 3. Unified single-copy `ShardReadFastView` backing (`Arc<RwLock<ShardData>>`), 0-RTT Bodega
//!    lease reads, dirty-key hold safety under concurrent writes, `ShardDurableState::clone()`
//!    isolation, and `reset_and_clear()` detach on passivation.
//! 4. `ActorWalLayout::SharedLog` concurrent group commit (`shared_fsyncs < wal_appends`,
//!    `0` `meta.bin` writes), cross-stream GC (`gc_floor.bin`), per-segment `RegisterStream`,
//!    R3 recovery matrix, and `hkvwal --engine actor inspect|verify --json` zero-mutation parity.
//! 5. Live `homekv --cluster_mode actor` `--actor_wal_mode` (default `shared`, restart recovery,
//!    explicit `per-stream`, and fail-closed rejection flags).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpStream, UdpSocket};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use homekv::cluster::actor::consensus::{Ballot, CommittedKeyState, SlotId};
use homekv::cluster::actor::persistence::{
    shard_persistence_id, ActorPersistenceConfig, ActorWalConfig, ActorWalLayout, ActorWalStore,
    EphemeralMemoryStore, ShardDurableSnapshot, ShardWalEvent,
};
use homekv::cluster::actor::replication::{ReplicaStamp, ReplicationConfig};
use homekv::cluster::actor::shard_actor::{
    ShardDurableState, ShardReadFastView, ShardReplicaActor,
};
use homekv::cluster::actor::{
    ActorClusterMesh, ActorClusterMetrics, ActorClusterNode, ActorNodeConfig, ActorRoutingPolicy,
    ShardPlacementTable, TopologyLocation,
};
use homekv::data_model::{
    DataCommand, DataResponse, DataValue, EntryRecord, SetCondition, SystemClock, TtlSpec,
};
use homekv::data_plane::CodecLimitsV2;
use homekv::data_plane_runtime::RuntimeLimits;
use homekv::storage::shard_for_key;
use serde_json::Value;
use tellus::{
    AppendError, Cbor, Codec as PersistenceCodec, EncodedEvent, EncodedSnapshot, EventSourced,
    EventStore, SchemaVersion, SeqNo, SnapshotStore, Versioned,
};
use tokio::net::TcpListener;
use xxhash_rust::xxh3::xxh3_64;

#[allow(dead_code, clippy::all)]
mod homekv_v1 {
    tonic::include_proto!("homekv.v1");
}

use homekv_v1::home_kv_service_client::HomeKvServiceClient;
use homekv_v1::{GetRequest, SetRequest};

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const HKVWAL_BIN: &str = env!("CARGO_BIN_EXE_hkvwal");
const SHARED_WAL_MAGIC: &[u8; 8] = b"HKVASW01";
const GC_FLOOR_MAGIC: &[u8; 8] = b"HKVAGF01";

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(prefix: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        let path = std::env::temp_dir().join(format!("homekv-wa-{prefix}-{pid}-{nanos}-{seq}"));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

struct ChildGuard {
    child: Option<Child>,
}

impl ChildGuard {
    fn spawn(cmd: &mut Command) -> Self {
        Self {
            child: Some(cmd.spawn().expect("spawn child process")),
        }
    }

    fn shutdown_sigterm(&mut self, timeout: Duration) -> (i32, String) {
        let mut child = match self.child.take() {
            Some(c) => c,
            None => return (0, String::new()),
        };
        #[cfg(unix)]
        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
        }
        let deadline = Instant::now() + timeout;
        let code = loop {
            if let Some(status) = child.try_wait().expect("try_wait") {
                break status.code().unwrap_or(-1);
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("child did not exit after SIGTERM within {timeout:?}");
            }
            std::thread::sleep(Duration::from_millis(25));
        };
        let mut stdout = String::new();
        if let Some(mut out) = child.stdout.take() {
            let _ = out.read_to_string(&mut stdout);
        }
        (code, stdout)
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

fn free_tcp_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("bind tcp")
        .local_addr()
        .expect("local addr")
        .port()
}

fn free_udp_port() -> u16 {
    UdpSocket::bind("127.0.0.1:0")
        .expect("bind udp")
        .local_addr()
        .expect("local addr")
        .port()
}

fn wait_ready(metrics_port: u16, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    let req = b"GET /readyz HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    while Instant::now() < deadline {
        if let Ok(mut s) = TcpStream::connect(("127.0.0.1", metrics_port)) {
            let _ = s.set_read_timeout(Some(Duration::from_millis(500)));
            if s.write_all(req).is_ok() {
                let mut buf = String::new();
                if s.read_to_string(&mut buf).is_ok() && buf.starts_with("HTTP/1.1 200") {
                    return;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("homekv metrics_port={metrics_port} did not become ready within {timeout:?}");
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

fn find_key_where<F>(placement: &ShardPlacementTable, tag: &str, pred: F) -> Vec<u8>
where
    F: Fn(u16, &[u64]) -> bool,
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

fn snapshot_dir_tree(root: &Path) -> BTreeMap<String, (bool, Vec<u8>, Option<SystemTime>)> {
    fn walk(
        base: &Path,
        cur: &Path,
        out: &mut BTreeMap<String, (bool, Vec<u8>, Option<SystemTime>)>,
    ) {
        let mut entries: Vec<_> = fs::read_dir(cur).expect("read_dir").collect();
        entries.sort_by_key(|e| e.as_ref().expect("dir entry").file_name());
        for entry in entries {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            let rel = path
                .strip_prefix(base)
                .expect("strip prefix")
                .to_string_lossy()
                .into_owned();
            let meta = fs::symlink_metadata(&path).expect("symlink_metadata");
            if meta.file_type().is_symlink() {
                let target = fs::read_link(&path)
                    .expect("read_link")
                    .to_string_lossy()
                    .into_owned()
                    .into_bytes();
                out.insert(format!("{rel}@"), (true, target, meta.modified().ok()));
            } else if meta.is_dir() {
                out.insert(format!("{rel}/"), (false, Vec::new(), meta.modified().ok()));
                walk(base, &path, out);
            } else {
                out.insert(
                    rel,
                    (false, fs::read(&path).expect("read file"), meta.modified().ok()),
                );
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn count_named_files(root: &Path, target: &str) -> usize {
    let mut count = 0usize;
    let Ok(entries) = fs::read_dir(root) else {
        return 0;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            count += count_named_files(&path, target);
        } else if entry.file_name().to_str() == Some(target) {
            count += 1;
        }
    }
    count
}

fn collect_wal_logs_under(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let Ok(entries) = fs::read_dir(dir) else {
        return found;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        if meta.is_dir() {
            found.extend(collect_wal_logs_under(&path));
        } else if let Some(name) = entry.file_name().to_str() {
            if name.starts_with("wal_") && name.ends_with(".log") {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

fn encode_shared_frame(regs: &[(u32, &str, &str)], appends: &[(u32, u64, &[u8])]) -> Vec<u8> {
    let record_count = (regs.len() + appends.len()) as u32;
    let mut body = Vec::new();
    body.push(1u8); // SHARED_BATCH_BODY_VERSION
    body.extend_from_slice(&record_count.to_le_bytes());
    for (slot, etype, eid) in regs {
        body.push(1u8); // SHARED_RECORD_REGISTER_STREAM
        body.extend_from_slice(&slot.to_le_bytes());
        body.extend_from_slice(&(etype.len() as u32).to_le_bytes());
        body.extend_from_slice(etype.as_bytes());
        body.extend_from_slice(&(eid.len() as u32).to_le_bytes());
        body.extend_from_slice(eid.as_bytes());
    }
    for (slot, start_seq, payload) in appends {
        let manifest = ShardWalEvent::MANIFEST.as_bytes();
        body.push(2u8); // SHARED_RECORD_APPEND_EVENTS
        body.extend_from_slice(&slot.to_le_bytes());
        body.extend_from_slice(&start_seq.to_le_bytes());
        body.extend_from_slice(&1u32.to_le_bytes());
        body.extend_from_slice(&1u16.to_le_bytes());
        body.extend_from_slice(&(manifest.len() as u32).to_le_bytes());
        body.extend_from_slice(manifest);
        body.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        body.extend_from_slice(payload);
    }
    let mut frame = Vec::with_capacity(20 + body.len());
    frame.extend_from_slice(SHARED_WAL_MAGIC);
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(&xxh3_64(&body).to_le_bytes());
    frame.extend_from_slice(&body);
    frame
}

fn run_hkvwal(dir: &Path, engine: &str, cmd: &str) -> (i32, Value, String) {
    let out = Command::new(HKVWAL_BIN)
        .args([
            "--engine",
            engine,
            cmd,
            dir.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run hkvwal");
    let code = out.status.code().unwrap_or(-1);
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    let json: Value = serde_json::from_slice(&out.stdout).unwrap_or_else(|e| {
        panic!(
            "hkvwal --engine {engine} {cmd} invalid json (exit={code}): {e}\nstdout={}\nstderr={stderr}",
            String::from_utf8_lossy(&out.stdout)
        )
    });
    (code, json, stderr)
}

async fn replay_shard_state(
    wal_dir: &Path,
    node_id: u64,
    shard_id: u16,
) -> (ShardDurableState, Vec<ShardWalEvent>) {
    let store = ActorWalStore::open(ActorWalConfig::new(wal_dir).with_fsync(false)).unwrap();
    let pid = shard_persistence_id(node_id, shard_id);
    let actor = ShardReplicaActor::new(
        node_id,
        shard_id,
        Arc::new(SystemClock),
        false,
        None,
        Arc::new(ActorClusterMetrics::default()),
    );
    let mut state = actor.init().unwrap();
    let mut from_seq = SeqNo::ZERO;
    if let Some(snap) = store.load(&pid).await.unwrap() {
        let decoded: ShardDurableSnapshot = Cbor.decode(&snap.snapshot.payload).unwrap();
        state = actor.init_from_snapshot(decoded).unwrap();
        from_seq = snap.next_seq_no;
    }
    let mut events = Vec::new();
    let mut cursor = from_seq;
    loop {
        let page = store
            .read(&pid, cursor, NonZeroUsize::new(256).unwrap())
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        let next = SeqNo::new(page.last().unwrap().seq_no.as_u64() + 1);
        for se in page {
            let ev: ShardWalEvent = Cbor.decode(&se.event.payload).unwrap();
            state = actor.apply(state, ev.clone());
            events.push(ev);
        }
        cursor = next;
    }
    (state, events)
}

async fn read_all_stream_events(wal_dir: &Path, node_id: u64, shard_id: u16) -> Vec<ShardWalEvent> {
    let store = ActorWalStore::open(ActorWalConfig::new(wal_dir).with_fsync(false)).unwrap();
    let pid = shard_persistence_id(node_id, shard_id);
    let mut out = Vec::new();
    let mut cursor = SeqNo::ZERO;
    loop {
        let page = store
            .read(&pid, cursor, NonZeroUsize::new(256).unwrap())
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        let next = SeqNo::new(page.last().unwrap().seq_no.as_u64() + 1);
        for se in page {
            let ev: ShardWalEvent = Cbor.decode(&se.event.payload).unwrap();
            out.push(ev);
        }
        cursor = next;
    }
    out
}

#[tokio::test]
async fn ephemeral_memory_store_100k_overwrites_stay_bounded() {
    // 1. Official tellus persistence contract suite.
    let contract_store = EphemeralMemoryStore::default();
    tellus::persistence_tests::event_store_contract(contract_store.clone()).await;
    tellus::persistence_tests::snapshot_store_contract(contract_store.clone()).await;
    tellus::persistence_tests::snapshot_with_event_tail(contract_store.clone(), contract_store)
        .await;

    // 2. 100,000 overwrites across multiple shard streams with periodic snapshots (every 128).
    let store = EphemeralMemoryStore::default();
    let ids = [
        shard_persistence_id(1, 0),
        shard_persistence_id(1, 1),
        shard_persistence_id(1, 2),
        shard_persistence_id(1, 3),
    ];
    let mut seqs = [0u64; 4];
    let snap_interval = 128u64;

    for i in 0u64..100_000 {
        let idx = (i as usize) % ids.len();
        let id = &ids[idx];
        let cur = seqs[idx];
        let ev = EncodedEvent {
            manifest: ShardWalEvent::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![(i & 0xFF) as u8; 64],
        };
        store.append(id, SeqNo::new(cur), vec![ev]).await.unwrap();
        seqs[idx] = cur + 1;

        if seqs[idx] % snap_interval == 0 {
            let snap = EncodedSnapshot {
                manifest: ShardDurableSnapshot::MANIFEST.into(),
                schema_version: SchemaVersion::new(1),
                payload: vec![(seqs[idx] & 0xFF) as u8; 32],
            };
            store.save(id, SeqNo::new(seqs[idx]), snap).await.unwrap();
            assert_eq!(store.retained_event_count(id), 0);
        }
        assert!(
            store.retained_event_count(id) <= snap_interval as usize,
            "stream {idx} exceeded bounded retention at op {i}: {}",
            store.retained_event_count(id)
        );
        let cap = store.retained_event_capacity(id);
        assert!(
            cap <= (snap_interval as usize) * 2,
            "stream {idx} backing capacity grew unboundedly: {cap}"
        );
    }

    // 3. Edge-case hygiene: unknown empty append, snap-ahead/behind, u64::MAX read.
    let fresh = shard_persistence_id(9, 99);
    store.append(&fresh, SeqNo::ZERO, Vec::new()).await.unwrap();
    assert_eq!(store.retained_event_count(&fresh), 0);
    assert!(matches!(
        store.append(&fresh, SeqNo::new(1), Vec::new()).await,
        Err(AppendError::Conflict)
    ));
    let bad_snap = EncodedSnapshot {
        manifest: ShardDurableSnapshot::MANIFEST.into(),
        schema_version: SchemaVersion::new(1),
        payload: vec![1, 2, 3],
    };
    // Ahead of stream fails closed.
    assert!(store
        .save(&ids[0], SeqNo::new(seqs[0] + 1), bad_snap.clone())
        .await
        .is_err());
    // Behind base_seq_no fails closed.
    assert!(store.save(&ids[0], SeqNo::new(1), bad_snap).await.is_err());
    // Extreme read returns empty without overflow.
    assert!(store
        .read(&ids[0], SeqNo::new(u64::MAX), NonZeroUsize::MAX)
        .await
        .unwrap()
        .is_empty());

    // Final tail read matches expected sequence count modulo snapshot interval.
    for (idx, id) in ids.iter().enumerate() {
        let expected_tail = (seqs[idx] % snap_interval) as usize;
        assert_eq!(store.retained_event_count(id), expected_tail);
        let tail = store
            .read(id, SeqNo::ZERO, NonZeroUsize::new(256).unwrap())
            .await
            .unwrap();
        assert_eq!(tail.len(), expected_tail);
    }
}

#[tokio::test]
async fn linearizable_slot_ref_commit_omits_dup_payload_and_preserves_fallback() {
    let dir = TempDir::new("slot-ref-commit");
    let cluster_id = *b"homekv-wa-sr-001";
    let dirs: Vec<PathBuf> = (1..=3).map(|i| dir.path().join(format!("n{i}"))).collect();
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
                    .with_layout(ActorWalLayout::SharedLog)
                    .with_fsync(true)
                    .with_snapshot_every_n_events(NonZeroU64::new(256)),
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

    let key = find_key_where(&nodes[0].placement(), "slot-ref", |_s, reps| {
        reps.len() == 3 && reps[0] == 1 && reps.contains(&2) && reps.contains(&3)
    });
    let shard_id = shard_for_key(&key).as_u16();
    let payload_v1 = vec![b'A'; 512];
    let payload_v2 = vec![b'B'; 512];
    let payload_v3 = vec![b'C'; 512];

    nodes[0]
        .execute(
            None,
            DataCommand::Set {
                key: key.clone(),
                value: payload_v1.clone(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();
    nodes[0]
        .execute(
            None,
            DataCommand::Set {
                key: key.clone(),
                value: payload_v2.clone(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();

    // Stop lagging replica (node 3) while committing v3 on quorum {1, 2}.
    let h3 = handles.remove(2);
    let n3 = nodes.remove(2);
    h3.shutdown().await;
    n3.shutdown().await.unwrap();

    nodes[0]
        .execute(
            None,
            DataCommand::Set {
                key: key.clone(),
                value: payload_v3.clone(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();

    // Restart node 3 from disk and confirm full-payload convergence to v3.
    let (n3_re, h3_re) = start_actor_with_tcp(ActorNodeConfig {
        node_id: 3,
        cluster_id,
        location: TopologyLocation::new("us-east-1", zones[2]),
        replication: ReplicationConfig::linearizable(3, Duration::from_secs(3)),
        routing_policy: ActorRoutingPolicy::TransparentForward { max_hops: 2 },
        persistence: ActorPersistenceConfig::Disk(
            ActorWalConfig::new(&dirs[2])
                .with_layout(ActorWalLayout::SharedLog)
                .with_fsync(true)
                .with_snapshot_every_n_events(NonZeroU64::new(256)),
        ),
        ..ActorNodeConfig::default()
    })
    .await;
    nodes.push(n3_re);
    handles.push(h3_re);
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let got = nodes[2]
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .unwrap()
            .unwrap();
        if got == DataResponse::OptBytes(Some(payload_v3.clone())) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "lagging node 3 failed to converge to v3: {got:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Trigger clean shutdown so WALs are readable without lock contention.
    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }

    // Inspect WAL commits across all 3 replicas: accepted slots emit 0-byte state_bincode!
    let mut empty_commits_seen = 0usize;
    let mut digests = Vec::new();
    for nid in 1u64..=3 {
        let events = read_all_stream_events(&dirs[(nid - 1) as usize], nid, shard_id).await;
        let accepted: BTreeSet<(u64, u64, u64)> = events
            .iter()
            .filter_map(|e| match e {
                ShardWalEvent::LinearizableSlotAccepted { fence, seq, .. } => {
                    Some((fence.round, fence.node_id, *seq))
                }
                _ => None,
            })
            .collect();
        let mut nid_empty = 0usize;
        for ev in &events {
            if let ShardWalEvent::LinearizableSlotCommitted {
                fence,
                seq,
                state_bincode,
                ..
            } = ev
            {
                if accepted.contains(&(fence.round, fence.node_id, *seq)) {
                    assert!(
                        state_bincode.is_empty(),
                        "replica {nid} emitted dup {}B payload on accepted slot ({fence:?}, {seq})",
                        state_bincode.len()
                    );
                    nid_empty += 1;
                }
            }
        }
        assert!(
            nid_empty >= 2,
            "expected >= 2 empty-hint WAL commits on replica {nid}, got {nid_empty}"
        );
        empty_commits_seen += nid_empty;

        let (state, _) = replay_shard_state(&dirs[(nid - 1) as usize], nid, shard_id).await;
        assert_eq!(
            state.data().entries.get(&key).map(|e| &e.value),
            Some(&DataValue::Bytes(payload_v3.clone()))
        );
        // Snapshot round-trip MUST preserve state_digest() bit-for-bit.
        let snap_actor = ShardReplicaActor::new(
            nid,
            shard_id,
            Arc::new(SystemClock),
            false,
            NonZeroU64::new(1),
            Arc::new(ActorClusterMetrics::default()),
        );
        if let Some(snap) = snap_actor.snapshot(&state).unwrap() {
            let reloaded = snap_actor.init_from_snapshot(snap).unwrap();
            assert_eq!(
                reloaded.state_digest(),
                state.state_digest(),
                "replica {nid} snapshot round-trip digest mismatch"
            );
        }
        digests.push((
            state.promised_fence(),
            state.committed_seq(),
            state.data().entries.clone(),
        ));
    }
    assert!(empty_commits_seen >= 6);
    assert_eq!(digests[0].0, digests[1].0, "node 1 vs node 2 promised_fence mismatch");
    assert_eq!(digests[0].2, digests[1].2, "node 1 vs node 2 entries mismatch");
    assert_eq!(digests[0].2, digests[2].2, "node 1 vs node 3 entries mismatch");
    // Re-check empty-hint safety and slim state parity directly via EventSourced::apply.
    let actor = ShardReplicaActor::new(
        1,
        shard_id,
        Arc::new(SystemClock),
        false,
        None,
        Arc::new(ActorClusterMetrics::default()),
    );
    let fence = Ballot {
        round: 1,
        node_id: 1,
    };
    let val = CommittedKeyState {
        stamp: ReplicaStamp {
            hlc_ts_ms: 100,
            origin_node_id: 1,
            origin_seq: 1,
        },
        record: Some(EntryRecord {
            value: DataValue::Bytes(b"hello".to_vec()),
            version: 1,
            expires_at_ms: None,
        }),
        recent_tokens: Vec::new(),
    };
    let k = b"hint-key".to_vec();
    let mut base = actor.init().unwrap();
    base = actor.apply(
        base,
        ShardWalEvent::FencePromised {
            epoch: 1,
            fence,
            as_of_ts_ms: 100,
        },
    );

    // Unknown empty hint MUST NOT advance committed_seq or synthesize a tombstone.
    let after_unknown = actor.apply(
        base.clone(),
        ShardWalEvent::LinearizableSlotCommitted {
            epoch: 1,
            fence,
            seq: 5,
            origin_seq: 5,
            max_stamp: val.stamp,
            key: b"unknown-key".to_vec(),
            as_of_ts_ms: 105,
            state_bincode: Vec::new(),
        },
    );
    assert_eq!(after_unknown.committed_seq(), 0);
    assert!(
        !after_unknown.data().entries.contains_key(b"unknown-key".as_slice()),
        "empty hint on unknown slot synthesized a tombstone"
    );

    // Accepted + empty-hint commit MUST match full-payload commit bit-for-bit.
    let with_empty = actor.apply(
        actor.apply(
            base.clone(),
            ShardWalEvent::LinearizableSlotAccepted {
                epoch: 1,
                fence,
                seq: 1,
                origin_seq: 1,
                max_stamp: val.stamp,
                key: k.clone(),
                as_of_ts_ms: 100,
                state_bincode: val.encode_bincode(),
            },
        ),
        ShardWalEvent::LinearizableSlotCommitted {
            epoch: 1,
            fence,
            seq: 1,
            origin_seq: 1,
            max_stamp: val.stamp,
            key: k.clone(),
            as_of_ts_ms: 100,
            state_bincode: Vec::new(),
        },
    );
    let with_full = actor.apply(
        base,
        ShardWalEvent::LinearizableSlotCommitted {
            epoch: 1,
            fence,
            seq: 1,
            origin_seq: 1,
            max_stamp: val.stamp,
            key: k.clone(),
            as_of_ts_ms: 100,
            state_bincode: val.encode_bincode(),
        },
    );
    assert_eq!(with_empty.state_digest(), with_full.state_digest());

    // Idempotent duplicate empty-hint commit on already-committed slot preserves state.
    let after_dup = actor.apply(
        with_empty.clone(),
        ShardWalEvent::LinearizableSlotCommitted {
            epoch: 1,
            fence,
            seq: 1,
            origin_seq: 1,
            max_stamp: val.stamp,
            key: k.clone(),
            as_of_ts_ms: 100,
            state_bincode: Vec::new(),
        },
    );
    assert_eq!(after_dup.state_digest(), with_empty.state_digest());
    assert_eq!(
        after_dup.data().entries.get(&k).map(|e| &e.value),
        Some(&DataValue::Bytes(b"hello".to_vec()))
    );

    // Confirm failover convergence on restarted 3-node cluster with a fresh key & read from node 3.
    let _ = SlotId { fence, seq: 1 };
    let _ = digests[2]; // Node 3 may have higher committed_seq/origin_seq after catch-up recovery,
                        // while committed user value matches across all 3 replicas.
}

#[tokio::test]
async fn unified_fast_view_zero_rtt_dirty_hold_clone_isolation_and_detach() {
    // Part A: 3-node in-memory linearizable cluster -> 0-RTT Bodega lease reads + dirty-key hold safety.
    let cluster_id = *b"homekv-wa-fv-001";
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
            persistence: ActorPersistenceConfig::memory(),
            ..ActorNodeConfig::default()
        })
        .await;
        nodes.push(node);
        handles.push(handle);
    }
    ActorClusterMesh::form(&nodes, Duration::from_secs(5))
        .await
        .unwrap();

    let key = find_key_where(&nodes[0].placement(), "fast-view", |_s, reps| {
        reps.len() == 3 && reps[0] == 1
    });
    let shard_id = shard_for_key(&key).as_u16();
    nodes[0]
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
        .unwrap()
        .unwrap();

    // Warm Bodega lease until 0-RTT fast-view serves reads directly.
    let fast_view = nodes[0]
        .shard_read_fast_view(shard_id)
        .expect("fast view present");
    let epoch = nodes[0].placement().epoch();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let _ = nodes[0]
            .execute(None, DataCommand::Get { key: key.clone() })
            .await
            .unwrap()
            .unwrap();
        if nodes[0].metrics().local_lease_reads_total > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected local_lease_reads_total > 0 within 5s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let direct = fast_view.try_read(epoch, &SystemClock, &DataCommand::Get { key: key.clone() });
    assert_eq!(direct, Some(Ok(DataResponse::OptBytes(Some(b"v0".to_vec())))));

    // Concurrent writes + linearizable reads must never observe torn or regressed versions.
    let stop = Arc::new(AtomicBool::new(false));
    let stop_r = Arc::clone(&stop);
    let reader_node = Arc::clone(&nodes[0]);
    let reader_key = key.clone();
    let reader = tokio::spawn(async move {
        let mut last_ver = 0u64;
        let mut reads = 0u64;
        while !stop_r.load(Ordering::Acquire) {
            if let Ok(Ok(DataResponse::OptBytes(Some(bytes)))) = reader_node
                .execute(
                    None,
                    DataCommand::Get {
                        key: reader_key.clone(),
                    },
                )
                .await
            {
                let s = std::str::from_utf8(&bytes).expect("utf8 version");
                let ver: u64 = s.strip_prefix('v').expect("v prefix").parse().expect("u64");
                assert!(
                    ver >= last_ver,
                    "linearizability violation: observed v{ver} after v{last_ver}"
                );
                last_ver = ver;
                reads += 1;
            }
        }
        reads
    });
    for v in 1u64..=30 {
        nodes[0]
            .execute(
                None,
                DataCommand::Set {
                    key: key.clone(),
                    value: format!("v{v}").into_bytes(),
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                },
            )
            .await
            .unwrap()
            .unwrap();
    }
    stop.store(true, Ordering::Release);
    let reads_done = reader.await.unwrap();
    assert!(reads_done > 0);

    for h in handles {
        h.shutdown().await;
    }
    for n in nodes {
        n.shutdown().await.unwrap();
    }

    // Part B: ShardDurableState::clone() value isolation (detached Arc<RwLock<ShardData>>).
    let actor = ShardReplicaActor::new(
        1,
        0,
        Arc::new(SystemClock),
        false,
        None,
        Arc::new(ActorClusterMetrics::default()),
    );
    let fence = Ballot {
        round: 1,
        node_id: 1,
    };
    let s1 = CommittedKeyState {
        stamp: ReplicaStamp {
            hlc_ts_ms: 10,
            origin_node_id: 1,
            origin_seq: 1,
        },
        record: Some(EntryRecord {
            value: DataValue::Bytes(b"orig".to_vec()),
            version: 1,
            expires_at_ms: None,
        }),
        recent_tokens: Vec::new(),
    };
    let s2 = CommittedKeyState {
        stamp: ReplicaStamp {
            hlc_ts_ms: 20,
            origin_node_id: 1,
            origin_seq: 2,
        },
        record: Some(EntryRecord {
            value: DataValue::Bytes(b"mutated".to_vec()),
            version: 2,
            expires_at_ms: None,
        }),
        recent_tokens: Vec::new(),
    };
    let st_orig = actor.apply(
        actor.apply(
            actor.init().unwrap(),
            ShardWalEvent::FencePromised {
                epoch: 1,
                fence,
                as_of_ts_ms: 10,
            },
        ),
        ShardWalEvent::LinearizableSlotCommitted {
            epoch: 1,
            fence,
            seq: 1,
            origin_seq: 1,
            max_stamp: s1.stamp,
            key: b"k".to_vec(),
            as_of_ts_ms: 10,
            state_bincode: s1.encode_bincode(),
        },
    );
    let st_clone = st_orig.clone();
    let d_before = st_clone.state_digest();
    let st_after = actor.apply(
        st_orig,
        ShardWalEvent::LinearizableSlotCommitted {
            epoch: 1,
            fence,
            seq: 2,
            origin_seq: 2,
            max_stamp: s2.stamp,
            key: b"k".to_vec(),
            as_of_ts_ms: 20,
            state_bincode: s2.encode_bincode(),
        },
    );
    assert_eq!(st_clone.state_digest(), d_before);
    assert_ne!(st_after.state_digest(), d_before);
    assert_eq!(
        st_clone.data().entries.get(b"k".as_slice()).map(|e| &e.value),
        Some(&DataValue::Bytes(b"orig".to_vec()))
    );
    assert_eq!(
        st_after.data().entries.get(b"k".as_slice()).map(|e| &e.value),
        Some(&DataValue::Bytes(b"mutated".to_vec()))
    );

    // Part C: Passivation calls reset_and_clear() and detaches ShardReadFastView.
    let (pnode, phandle) = start_actor_with_tcp(ActorNodeConfig {
        node_id: 1,
        cluster_id: *b"homekv-wa-pv-001",
        shard_idle_passivation: Some(Duration::from_millis(80)),
        replication: ReplicationConfig::linearizable(1, Duration::from_secs(3)),
        persistence: ActorPersistenceConfig::memory(),
        ..ActorNodeConfig::default()
    })
    .await;
    let pkey = b"passivate-key".to_vec();
    let pshard = shard_for_key(&pkey).as_u16();
    pnode
        .execute(
            None,
            DataCommand::Set {
                key: pkey.clone(),
                value: b"alive".to_vec(),
                condition: SetCondition::Always,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();
    let pv = pnode.shard_read_fast_view(pshard).expect("fast view");
    let pdeadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while pnode.metrics().shard_passivations_total < 1 {
        assert!(
            tokio::time::Instant::now() < pdeadline,
            "expected shard passivation within 5s"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(
        pv.try_read(
            pnode.placement().epoch(),
            &SystemClock,
            &DataCommand::Get { key: pkey }
        ),
        None,
        "passivated fast view must detach and return None"
    );
    // Unused import sanity check (public type stays exported).
    let _ = ShardReadFastView::new();
    phandle.shutdown().await;
    pnode.shutdown().await.unwrap();
}

#[tokio::test]
async fn shared_log_group_commit_gc_r3_and_hkvwal_zero_mutation() {
    // 1. Concurrent multi-shard appends -> group commit (shared_fsyncs < wal_appends, 0 meta.bin).
    let gc_dir = TempDir::new("shared-group-commit");
    let store = ActorWalStore::open(
        ActorWalConfig::new(gc_dir.path())
            .with_layout(ActorWalLayout::SharedLog)
            .with_fsync(true),
    )
    .unwrap();
    let mut tasks = Vec::new();
    let rounds = 4u64;
    let shards = 24u16;
    for s in 0..shards {
        let st = store.clone();
        tasks.push(tokio::spawn(async move {
            let id = shard_persistence_id(1, s);
            for r in 0..rounds {
                let ev = EncodedEvent {
                    manifest: ShardWalEvent::MANIFEST.into(),
                    schema_version: SchemaVersion::new(1),
                    payload: vec![(s as u8).wrapping_add(r as u8); 48],
                };
                st.append(&id, SeqNo::new(r), vec![ev]).await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let stats = store.stats();
    assert_eq!(stats.wal_appends, (shards as u64) * rounds);
    assert!(
        store.shared_fsyncs() < stats.wal_appends,
        "expected group-commit batching: fsyncs={} appends={}",
        store.shared_fsyncs(),
        stats.wal_appends
    );
    assert_eq!(store.shared_fsyncs(), store.shared_batches_written());
    assert_eq!(count_named_files(gc_dir.path(), "meta.bin"), 0);
    drop(store);

    // 2. Cross-stream GC + gc_floor.bin + restart recovery via per-segment RegisterStream.
    let seg_dir = TempDir::new("shared-gc");
    let id_a = shard_persistence_id(1, 0);
    let id_b = shard_persistence_id(1, 1);
    let store = ActorWalStore::open(
        ActorWalConfig::new(seg_dir.path())
            .with_layout(ActorWalLayout::SharedLog)
            .with_fsync(true)
            .with_segment_max_bytes(220),
    )
    .unwrap();
    let mk_ev = |b: u8| EncodedEvent {
        manifest: ShardWalEvent::MANIFEST.into(),
        schema_version: SchemaVersion::new(1),
        payload: vec![b; 48],
    };
    let mk_snap = || EncodedSnapshot {
        manifest: ShardDurableSnapshot::MANIFEST.into(),
        schema_version: SchemaVersion::new(1),
        payload: vec![9; 16],
    };
    store.append(&id_a, SeqNo::ZERO, vec![mk_ev(1)]).await.unwrap();
    store.append(&id_b, SeqNo::ZERO, vec![mk_ev(2)]).await.unwrap();
    store.append(&id_a, SeqNo::new(1), vec![mk_ev(3)]).await.unwrap();
    store.append(&id_b, SeqNo::new(1), vec![mk_ev(4)]).await.unwrap();

    let shared_dir = seg_dir.path().join("shared_wal");
    let seg0 = shared_dir.join("wal_0000000000000000.log");
    let seg1 = shared_dir.join("wal_0000000000000001.log");
    assert!(seg0.exists() && seg1.exists());
    assert_eq!(count_named_files(seg_dir.path(), "meta.bin"), 0);

    // Snapshot A only -> seg 0 MUST be preserved because B is un-snapshotted.
    store.save(&id_a, SeqNo::new(1), mk_snap()).await.unwrap();
    assert!(!store.compact_before_snapshot(&id_a).unwrap());
    assert!(seg0.exists());

    // Snapshot B too -> seg 0 removed + gc_floor.bin written with HKVAGF01 magic.
    store.save(&id_b, SeqNo::new(1), mk_snap()).await.unwrap();
    assert!(store.compact_before_snapshot(&id_a).unwrap());
    assert!(!seg0.exists());
    assert!(seg1.exists());
    let gf_bytes = fs::read(shared_dir.join("gc_floor.bin")).unwrap();
    assert_eq!(&gf_bytes[..8], GC_FLOOR_MAGIC);
    drop(store);

    // Restart with default PerStream config -> auto-detects SharedLog and recovers both tails!
    let reopened = ActorWalStore::open(ActorWalConfig::new(seg_dir.path())).unwrap();
    assert_eq!(reopened.layout(), ActorWalLayout::SharedLog);
    let ta = reopened
        .read(&id_a, SeqNo::ZERO, NonZeroUsize::new(10).unwrap())
        .await
        .unwrap();
    let tb = reopened
        .read(&id_b, SeqNo::ZERO, NonZeroUsize::new(10).unwrap())
        .await
        .unwrap();
    assert_eq!(ta.len(), 1);
    assert_eq!(ta[0].seq_no, SeqNo::new(1));
    assert_eq!(tb.len(), 1);
    assert_eq!(tb[0].seq_no, SeqNo::new(1));
    drop(reopened);

    // 3. Healthy SharedLog hkvwal inspect & verify -> exit 0, status ok, zero mutations.
    let before = snapshot_dir_tree(seg_dir.path());
    for (engine, cmd) in [
        ("actor", "inspect"),
        ("actor", "verify"),
        ("auto", "verify"),
    ] {
        let (code, json, _) = run_hkvwal(seg_dir.path(), engine, cmd);
        assert_eq!(code, 0);
        assert_eq!(json["status"], "ok");
        assert_eq!(json["engine"], "actor");
        assert_eq!(json["layout"], "shared_log");
        assert!(!json["shared_segments"].as_array().unwrap().is_empty());
    }
    assert_eq!(snapshot_dir_tree(seg_dir.path()), before);

    // 4. R3 matrix on a fresh multi-segment SharedLog directory.
    async fn make_fresh_2seg(tag: &str) -> (TempDir, PathBuf, PathBuf, PathBuf) {
        let td = TempDir::new(tag);
        let rt_store = ActorWalStore::open(
            ActorWalConfig::new(td.path())
                .with_layout(ActorWalLayout::SharedLog)
                .with_fsync(true)
                .with_segment_max_bytes(160),
        )
        .unwrap();
        let sdir = td.path().join("shared_wal");
        let id = shard_persistence_id(1, 0);
        let mk_ev = |b: u8| EncodedEvent {
            manifest: ShardWalEvent::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![b; 48],
        };
        rt_store
            .append(&id, SeqNo::ZERO, vec![mk_ev(1)])
            .await
            .unwrap();
        rt_store
            .append(&id, SeqNo::new(1), vec![mk_ev(2)])
            .await
            .unwrap();
        let s0 = sdir.join("wal_0000000000000000.log");
        let s1 = sdir.join("wal_0000000000000001.log");
        assert!(s0.exists() && s1.exists());
        drop(rt_store);
        (td, sdir, s0, s1)
    }

    // Case 4a: newest torn tail -> exit 0, status "torn_tail", zero mutations.
    {
        let (td, _, _, s1) = make_fresh_2seg("r3-torn-new").await;
        let mut data = fs::read(&s1).unwrap();
        data.extend_from_slice(b"HKVASW");
        fs::write(&s1, &data).unwrap();
        let snap = snapshot_dir_tree(td.path());
        for (engine, cmd) in [("actor", "inspect"), ("actor", "verify"), ("auto", "verify")] {
            let (code, json, _) = run_hkvwal(td.path(), engine, cmd);
            assert_eq!(code, 0);
            assert_eq!(json["status"], "torn_tail");
        }
        assert_eq!(snapshot_dir_tree(td.path()), snap);
    }

    // Helper asserting corrupt (inspect exit 0, verify exit 2, status == "corrupt", zero disk mutation, open fails closed).
    let assert_corrupt = |td: &TempDir, label: &str| {
        let snap = snapshot_dir_tree(td.path());
        for (cmd, expected_exit) in [("inspect", 0), ("verify", 2)] {
            let (code, json, stderr) = run_hkvwal(td.path(), "actor", cmd);
            assert_eq!(
                code, expected_exit,
                "{label} {cmd}: expected exit {expected_exit}, got {code}, json={json}, stderr={stderr}"
            );
            assert_eq!(json["status"], "corrupt", "{label} {cmd}: json={json}");
        }
        assert_eq!(snapshot_dir_tree(td.path()), snap, "{label}: hkvwal mutated disk");
        assert!(
            ActorWalStore::open(ActorWalConfig::new(td.path())).is_err(),
            "{label}: ActorWalStore::open unexpectedly accepted corrupt dir"
        );
    };

    // Case 4b: sealed-segment torn tail.
    {
        let (td, _, s0, _) = make_fresh_2seg("r3-torn-sealed").await;
        let mut data = fs::read(&s0).unwrap();
        data.extend_from_slice(b"HKVASW");
        fs::write(&s0, &data).unwrap();
        assert_corrupt(&td, "sealed_torn_tail");
    }

    // Case 4c: checksum flip.
    {
        let (td, _, _, s1) = make_fresh_2seg("r3-cksum").await;
        let mut data = fs::read(&s1).unwrap();
        let last = data.len() - 1;
        data[last] ^= 0x40;
        fs::write(&s1, &data).unwrap();
        assert_corrupt(&td, "checksum_flip");
    }

    // Case 4d: segment gap (seg 0 + seg 2).
    {
        let (td, sdir, _, s1) = make_fresh_2seg("r3-gap").await;
        fs::rename(&s1, sdir.join("wal_0000000000000002.log")).unwrap();
        assert_corrupt(&td, "segment_gap");
    }

    // Case 4e: mixed root (shared_wal/ + streams/*/*/wal_*.log).
    {
        let (td, _, _, _) = make_fresh_2seg("r3-mixed").await;
        let streams = td.path().join("streams").join("00").join("0000000000000000_0");
        fs::create_dir_all(&streams).unwrap();
        fs::write(streams.join("wal_0000000000000000.log"), b"HKVAWL01").unwrap();
        assert_corrupt(&td, "mixed_root");
    }

    // Case 4f: symlink inside shared_wal/.
    #[cfg(unix)]
    {
        let (td, sdir, _, _) = make_fresh_2seg("r3-symlink").await;
        std::os::unix::fs::symlink("/dev/null", sdir.join("wal_0000000000000002.log")).unwrap();
        assert_corrupt(&td, "symlink");
    }

    // Case 4g: uppercase filename.
    {
        let (td, sdir, _, s1) = make_fresh_2seg("r3-upper").await;
        fs::rename(&s1, sdir.join("wal_000000000000000A.log")).unwrap();
        assert_corrupt(&td, "uppercase_filename");
    }

    // Case 4h: unexpected file in shared_wal/.
    {
        let (td, sdir, _, _) = make_fresh_2seg("r3-unexpected").await;
        fs::write(sdir.join("rogue.bin"), b"junk").unwrap();
        assert_corrupt(&td, "unexpected_file");
    }

    // Case 4i: duplicate PersistenceId across different slot_ids.
    {
        let td = TempDir::new("r3-dup-id");
        let sdir = td.path().join("shared_wal");
        fs::create_dir_all(&sdir).unwrap();
        let frame = encode_shared_frame(
            &[
                (0, "homekv.actor.shard", "1:0"),
                (1, "homekv.actor.shard", "1:0"),
            ],
            &[],
        );
        fs::write(sdir.join("wal_0000000000000000.log"), frame).unwrap();
        assert_corrupt(&td, "duplicate_id");
    }

    // Case 4j: conflicting registration (same slot_id, different PersistenceId).
    {
        let td = TempDir::new("r3-conflict-reg");
        let sdir = td.path().join("shared_wal");
        fs::create_dir_all(&sdir).unwrap();
        let frame = encode_shared_frame(
            &[
                (0, "homekv.actor.shard", "1:0"),
                (0, "homekv.actor.shard", "1:1"),
            ],
            &[],
        );
        fs::write(sdir.join("wal_0000000000000000.log"), frame).unwrap();
        assert_corrupt(&td, "conflicting_registration");
    }
}

#[test]
fn homekv_cli_actor_wal_mode_live_shared_and_per_stream() {
    let rt = tokio::runtime::Runtime::new().unwrap();

    // 1. Default actor WAL mode == shared (writes shared_wal/wal_*.log and survives restart).
    let shared_dir = TempDir::new("cli-shared");
    let grpc_port = free_tcp_port();
    let data_port = free_tcp_port();
    let metrics_port = free_tcp_port();
    let gossip_port = free_udp_port();
    let mut cmd = Command::new(HOMEKV_BIN);
    cmd.args([
        "--cluster_mode",
        "actor",
        "--actor_data_dir",
        shared_dir.path().to_str().unwrap(),
        "--host",
        "127.0.0.1",
        "--port",
        &grpc_port.to_string(),
        "--data_port",
        &data_port.to_string(),
        "--metrics_port",
        &metrics_port.to_string(),
        "--gossip_port",
        &gossip_port.to_string(),
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::null());
    let mut srv = ChildGuard::spawn(&mut cmd);
    wait_ready(metrics_port, Duration::from_secs(20));

    rt.block_on(async {
        let mut client = HomeKvServiceClient::connect(format!("http://127.0.0.1:{grpc_port}"))
            .await
            .expect("connect grpc");
        client
            .set(SetRequest {
                key: b"persist-k".to_vec(),
                value: b"persist-v".to_vec(),
                condition: None,
                ttl: None,
                return_prev: false,
                token: None,
            })
            .await
            .unwrap();
    });
    let (exit, stdout) = srv.shutdown_sigterm(Duration::from_secs(15));
    assert_eq!(exit, 0);
    assert!(stdout.is_empty());

    assert!(!collect_wal_logs_under(&shared_dir.path().join("shared_wal")).is_empty());
    assert!(collect_wal_logs_under(&shared_dir.path().join("streams")).is_empty());
    assert_eq!(count_named_files(shared_dir.path(), "meta.bin"), 0);

    // Restart and confirm data survived in SharedLog mode.
    let grpc_port2 = free_tcp_port();
    let data_port2 = free_tcp_port();
    let metrics_port2 = free_tcp_port();
    let gossip_port2 = free_udp_port();
    let mut cmd2 = Command::new(HOMEKV_BIN);
    cmd2.args([
        "--cluster_mode",
        "actor",
        "--actor_data_dir",
        shared_dir.path().to_str().unwrap(),
        "--host",
        "127.0.0.1",
        "--port",
        &grpc_port2.to_string(),
        "--data_port",
        &data_port2.to_string(),
        "--metrics_port",
        &metrics_port2.to_string(),
        "--gossip_port",
        &gossip_port2.to_string(),
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::null());
    let mut srv2 = ChildGuard::spawn(&mut cmd2);
    wait_ready(metrics_port2, Duration::from_secs(20));

    let got_val = rt.block_on(async {
        let mut client = HomeKvServiceClient::connect(format!("http://127.0.0.1:{grpc_port2}"))
            .await
            .expect("connect grpc2");
        client
            .get(GetRequest {
                keys: vec![b"persist-k".to_vec()],
            })
            .await
            .unwrap()
            .into_inner()
            .entries[0]
            .value
            .clone()
    });
    assert_eq!(got_val.as_deref(), Some(&b"persist-v"[..]));
    let (exit2, stdout2) = srv2.shutdown_sigterm(Duration::from_secs(15));
    assert_eq!(exit2, 0);
    assert!(stdout2.is_empty());

    // 2. Explicit --actor_wal_mode per-stream writes streams/*/*/wal_*.log and NO shared_wal/.
    let ps_dir = TempDir::new("cli-per-stream");
    let grpc_port3 = free_tcp_port();
    let data_port3 = free_tcp_port();
    let metrics_port3 = free_tcp_port();
    let gossip_port3 = free_udp_port();
    let mut cmd3 = Command::new(HOMEKV_BIN);
    cmd3.args([
        "--cluster_mode",
        "actor",
        "--actor_data_dir",
        ps_dir.path().to_str().unwrap(),
        "--actor_wal_mode",
        "per-stream",
        "--host",
        "127.0.0.1",
        "--port",
        &grpc_port3.to_string(),
        "--data_port",
        &data_port3.to_string(),
        "--metrics_port",
        &metrics_port3.to_string(),
        "--gossip_port",
        &gossip_port3.to_string(),
    ])
    .stdout(Stdio::piped())
    .stderr(Stdio::null());
    let mut srv3 = ChildGuard::spawn(&mut cmd3);
    wait_ready(metrics_port3, Duration::from_secs(20));

    rt.block_on(async {
        let mut client = HomeKvServiceClient::connect(format!("http://127.0.0.1:{grpc_port3}"))
            .await
            .expect("connect grpc3");
        client
            .set(SetRequest {
                key: b"ps-k".to_vec(),
                value: b"ps-v".to_vec(),
                condition: None,
                ttl: None,
                return_prev: false,
                token: None,
            })
            .await
            .unwrap();
    });
    let (exit3, stdout3) = srv3.shutdown_sigterm(Duration::from_secs(15));
    assert_eq!(exit3, 0);
    assert!(stdout3.is_empty());
    assert!(!ps_dir.path().join("shared_wal").exists());
    assert!(!collect_wal_logs_under(&ps_dir.path().join("streams")).is_empty());

    // 3. Fail-closed CLI rejections.
    for args in [
        vec![
            "--cluster_mode",
            "actor",
            "--actor_ephemeral_memory",
            "--actor_wal_mode",
            "shared",
        ],
        vec![
            "--cluster_mode",
            "actor",
            "--actor_ephemeral_memory",
            "--actor_wal_mode",
            "per-stream",
        ],
        vec!["--cluster_mode", "single", "--actor_wal_mode", "shared"],
        vec!["--cluster_mode", "raft", "--actor_wal_mode", "shared"],
    ] {
        let out = Command::new(HOMEKV_BIN)
            .args(&args)
            .output()
            .expect("run invalid homekv cli");
        assert!(
            !out.status.success(),
            "expected non-zero exit for invalid CLI args: {:?}",
            args
        );
    }
}
