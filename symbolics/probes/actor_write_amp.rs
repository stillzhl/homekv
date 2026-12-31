#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

use std::collections::BTreeMap;
use std::fs;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use homekv::cluster::actor::consensus::{Ballot, CommittedKeyState};
use homekv::cluster::actor::persistence::{
    shard_persistence_id, ActorWalConfig, ActorWalLayout, ActorWalStore, EphemeralMemoryStore,
    ShardDurableSnapshot, ShardWalEvent,
};
use homekv::cluster::actor::replication::ReplicaStamp;
use homekv::cluster::actor::shard_actor::ShardReplicaActor;
use homekv::cluster::actor::{ActorClusterMetrics, ActorClusterMetricsSnapshot};
use homekv::cluster::sim::VoprBugMutation;
use homekv::data_model::{DataValue, EntryRecord, SystemClock};
use homekv::data_plane_runtime::DataPlaneV2MetricsSnapshot;
use serde_json::Value;
use tellus::{
    AppendError, EncodedEvent, EncodedSnapshot, EventSourced, EventStore, SchemaVersion, SeqNo,
    SnapshotStore, Versioned,
};
use xxhash_rust::xxh3::xxh3_64;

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
        let path = std::env::temp_dir().join(format!("nomos-wa-{prefix}-{pid}-{nanos}-{seq}"));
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

fn edn_bool(b: bool) -> &'static str {
    if b { "true" } else { "false" }
}

/// Pure-Rust SHA-1 (FIPS 180-4) for computing Git blob digests without `.git`.
fn sha1_hex(data: &[u8]) -> String {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xEFCD_AB89;
    let mut h2: u32 = 0x98BA_DCFE;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xC3D2_E1F0;
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }
    format!("{h0:08x}{h1:08x}{h2:08x}{h3:08x}{h4:08x}")
}

/// Pure-Rust SHA-256 (FIPS 180-4) for verifying .axl macro parity.
fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());
    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }
    format!(
        "{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}{:08x}",
        h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]
    )
}

fn git_blob_sha1(path: &Path) -> Option<String> {
    let bytes = fs::read(path).ok()?;
    let header = format!("blob {}\0", bytes.len());
    let mut payload = Vec::with_capacity(header.len() + bytes.len());
    payload.extend_from_slice(header.as_bytes());
    payload.extend_from_slice(&bytes);
    Some(sha1_hex(&payload))
}

fn extract_macro_sha256(path: &Path) -> Option<String> {
    let text = fs::read_to_string(path).ok()?;
    let start = text.find("(defmacro defactor-write-amp-harness")?;
    let marker = ":events ~events)))";
    let end = text[start..].find(marker)? + start + marker.len();
    Some(sha256_hex(text[start..end].as_bytes()))
}

struct SharedFacts {
    cargo_version_100: bool,
    lock_package_count: usize,
    parking_lot_count: usize,
    dp_series_count: usize,
    actor_series_count: usize,
    vopr_base_mutations_len: usize,
    formal_total: usize,
    protected_modules_present: usize,
    pinned_requirements_matched: usize,
}

fn inspect_shared_facts() -> SharedFacts {
    let cargo_toml = fs::read_to_string("Cargo.toml").unwrap_or_default();
    let pkg = cargo_toml.split("\n[features]").next().unwrap_or("");
    let cargo_version_100 = pkg.contains("version = \"1.0.0\"");

    let lock = fs::read_to_string("Cargo.lock").unwrap_or_default();
    let lock_package_count = lock.lines().filter(|l| *l == "[[package]]").count();
    let parking_lot_lock = lock.matches("name = \"parking_lot").count();
    let shard_actor = fs::read_to_string("src/cluster/actor/shard_actor.rs").unwrap_or_default();
    let coord = fs::read_to_string("src/cluster/actor/coordinator_actor.rs").unwrap_or_default();
    let persistence = fs::read_to_string("src/cluster/actor/persistence.rs").unwrap_or_default();
    let parking_lot_count = parking_lot_lock
        + coord.matches("parking_lot").count()
        + shard_actor.matches("parking_lot").count()
        + persistence.matches("parking_lot").count();

    let obligations = fs::read_to_string("symbolics/formal/obligations.edn").unwrap_or_default();
    let count_section = |key: &str, stop: &str| -> usize {
        let Some(after) = obligations.split(key).nth(1) else {
            return 0;
        };
        let section = after.split(stop).next().unwrap_or("");
        let inside = section
            .split('[')
            .nth(1)
            .and_then(|s| s.split(']').next())
            .unwrap_or("");
        inside.split('"').count() / 2
    };
    let formal_total = count_section(":proofs", ":witnesses")
        + count_section(":witnesses", ":mutants")
        + count_section(":mutants", ":requirements");

    let pinned = [
        ("specs/0001-homekv-v1/requirements.md", "22f8d4163e3e022e68b1dbb36c376d842e5f7ab8"),
        ("specs/0005-three-node-openraft/requirements.md", "22839371d9f513a568609b70e82575c1a2a7211b"),
        ("specs/0006-multi-raft-placement/requirements.md", "a96df8cd3a1859ed4a8143982dc3b8c3cdad2492"),
        ("specs/0007-persistence-hardening/requirements.md", "89c83db0d74861bbd8ebbaf928b6c2a673297c56"),
    ];
    let pinned_requirements_matched = pinned
        .iter()
        .filter(|(p, expected)| git_blob_sha1(Path::new(p)).as_deref() == Some(*expected))
        .count();

    let arch_modules = [
        "src/raft_data_plane.rs",
        "src/raft_network.rs",
        "src/raft_transport.rs",
        "src/raft_storage.rs",
        "src/raft.rs",
        "src/placement.rs",
        "src/placement_raft.rs",
        "src/routing.rs",
        "src/movement.rs",
        "src/rebalance.rs",
        "src/placement_node.rs",
        "src/group_registry.rs",
        "src/group_runtime.rs",
        "src/group_transport.rs",
        "src/data_model.rs",
        "src/client.rs",
    ];
    let protected_modules_present = arch_modules.iter().filter(|p| Path::new(p).exists()).count();

    SharedFacts {
        cargo_version_100,
        lock_package_count,
        parking_lot_count,
        dp_series_count: DataPlaneV2MetricsSnapshot::SERIES_COUNT,
        actor_series_count: ActorClusterMetricsSnapshot::SERIES_COUNT,
        vopr_base_mutations_len: VoprBugMutation::ALL.len(),
        formal_total,
        protected_modules_present,
        pinned_requirements_matched,
    }
}

fn snapshot_dir_tree(root: &Path) -> BTreeMap<String, (bool, Vec<u8>, Option<SystemTime>)> {
    fn walk(
        base: &Path,
        cur: &Path,
        out: &mut BTreeMap<String, (bool, Vec<u8>, Option<SystemTime>)>,
    ) {
        let Ok(rd) = fs::read_dir(cur) else {
            return;
        };
        for entry in rd.flatten() {
            let path = entry.path();
            let Ok(rel) = path.strip_prefix(base) else {
                continue;
            };
            let rel_s = rel.to_string_lossy().into_owned();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                let target = fs::read_link(&path)
                    .map(|p| p.to_string_lossy().into_owned().into_bytes())
                    .unwrap_or_default();
                out.insert(format!("{rel_s}@"), (true, target, meta.modified().ok()));
            } else if meta.is_dir() {
                out.insert(format!("{rel_s}/"), (false, Vec::new(), meta.modified().ok()));
                walk(base, &path, out);
            } else {
                let bytes = fs::read(&path).unwrap_or_default();
                out.insert(rel_s, (false, bytes, meta.modified().ok()));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn count_named_files(root: &Path, target: &str) -> usize {
    let mut count = 0usize;
    let Ok(rd) = fs::read_dir(root) else {
        return 0;
    };
    for entry in rd.flatten() {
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

fn encode_shared_frame(regs: &[(u32, &str, &str)]) -> Vec<u8> {
    let mut body = Vec::new();
    body.push(1u8);
    body.extend_from_slice(&(regs.len() as u32).to_le_bytes());
    for (slot, etype, eid) in regs {
        body.push(1u8);
        body.extend_from_slice(&slot.to_le_bytes());
        body.extend_from_slice(&(etype.len() as u32).to_le_bytes());
        body.extend_from_slice(etype.as_bytes());
        body.extend_from_slice(&(eid.len() as u32).to_le_bytes());
        body.extend_from_slice(eid.as_bytes());
    }
    let mut frame = Vec::with_capacity(20 + body.len());
    frame.extend_from_slice(SHARED_WAL_MAGIC);
    frame.extend_from_slice(&(body.len() as u32).to_le_bytes());
    frame.extend_from_slice(&xxh3_64(&body).to_le_bytes());
    frame.extend_from_slice(&body);
    frame
}

fn run_hkvwal(dir: &Path, engine: &str, cmd: &str) -> Option<(i32, Value)> {
    let out = Command::new(HKVWAL_BIN)
        .args(["--engine", engine, cmd, dir.to_str()?, "--json"])
        .output()
        .ok()?;
    let code = out.status.code()?;
    let json: Value = serde_json::from_slice(&out.stdout).ok()?;
    Some((code, json))
}

fn probe_memory_and_consensus(sf: &SharedFacts) -> String {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio rt");

    // 1. EphemeralMemoryStore bounded retention + edge hygiene.
    let ephemeral_store_bounded_ok = rt.block_on(async {
        let store = EphemeralMemoryStore::default();
        let id = shard_persistence_id(1, 0);
        let snap_interval = 128u64;
        for seq in 0u64..2_048 {
            let ev = EncodedEvent {
                manifest: ShardWalEvent::MANIFEST.into(),
                schema_version: SchemaVersion::new(1),
                payload: vec![(seq & 0xFF) as u8; 32],
            };
            if store.append(&id, SeqNo::new(seq), vec![ev]).await.is_err() {
                return false;
            }
            let next = seq + 1;
            if next % snap_interval == 0 {
                let snap = EncodedSnapshot {
                    manifest: ShardDurableSnapshot::MANIFEST.into(),
                    schema_version: SchemaVersion::new(1),
                    payload: vec![1; 16],
                };
                if store.save(&id, SeqNo::new(next), snap).await.is_err() {
                    return false;
                }
                if store.retained_event_count(&id) != 0 {
                    return false;
                }
            }
            if store.retained_event_count(&id) > snap_interval as usize
                || store.retained_event_capacity(&id) > (snap_interval as usize) * 2
            {
                return false;
            }
        }
        let fresh = shard_persistence_id(2, 7);
        let empty_zero = store.append(&fresh, SeqNo::ZERO, Vec::new()).await.is_ok()
            && store.retained_event_count(&fresh) == 0;
        let empty_nonzero = matches!(
            store.append(&fresh, SeqNo::new(1), Vec::new()).await,
            Err(AppendError::Conflict)
        );
        let snap = EncodedSnapshot {
            manifest: ShardDurableSnapshot::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![1],
        };
        let reject_ahead = store.save(&id, SeqNo::new(9_999), snap.clone()).await.is_err();
        let reject_behind = store.save(&id, SeqNo::new(1), snap).await.is_err();
        let extreme_read = store
            .read(&id, SeqNo::new(u64::MAX), NonZeroUsize::MAX)
            .await
            .map_or(false, |v| v.is_empty());
        empty_zero && empty_nonzero && reject_ahead && reject_behind && extreme_read
    });

    // 2. Slot-ref empty-hint promote/noop/unknown + clone isolation + slim state checks.
    let actor = ShardReplicaActor::new(
        1,
        0,
        Arc::new(SystemClock),
        false,
        None,
        Arc::new(ActorClusterMetrics::default()),
    );
    let fence = Ballot { round: 1, node_id: 1 };
    let val = CommittedKeyState {
        stamp: ReplicaStamp {
            hlc_ts_ms: 100,
            origin_node_id: 1,
            origin_seq: 1,
        },
        record: Some(EntryRecord {
            value: DataValue::Bytes(b"payload".to_vec()),
            version: 1,
            expires_at_ms: None,
        }),
        recent_tokens: Vec::new(),
    };
    let val2 = CommittedKeyState {
        stamp: ReplicaStamp {
            hlc_ts_ms: 101,
            origin_node_id: 1,
            origin_seq: 2,
        },
        record: Some(EntryRecord {
            value: DataValue::Bytes(b"payload2".to_vec()),
            version: 2,
            expires_at_ms: None,
        }),
        recent_tokens: Vec::new(),
    };
    let base = actor.apply(
        actor.init().unwrap(),
        ShardWalEvent::FencePromised { epoch: 1, fence, as_of_ts_ms: 100 },
    );
    let unknown = actor.apply(
        base.clone(),
        ShardWalEvent::LinearizableSlotCommitted {
            epoch: 1,
            fence,
            seq: 5,
            origin_seq: 5,
            max_stamp: val.stamp,
            key: b"unk".to_vec(),
            as_of_ts_ms: 105,
            state_bincode: Vec::new(),
        },
    );
    let with_empty = actor.apply(
        actor.apply(
            base.clone(),
            ShardWalEvent::LinearizableSlotAccepted {
                epoch: 1,
                fence,
                seq: 1,
                origin_seq: 1,
                max_stamp: val.stamp,
                key: b"k".to_vec(),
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
            key: b"k".to_vec(),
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
            key: b"k".to_vec(),
            as_of_ts_ms: 100,
            state_bincode: val.encode_bincode(),
        },
    );
    let after_dup = actor.apply(
        with_empty.clone(),
        ShardWalEvent::LinearizableSlotCommitted {
            epoch: 1,
            fence,
            seq: 1,
            origin_seq: 1,
            max_stamp: val.stamp,
            key: b"k".to_vec(),
            as_of_ts_ms: 100,
            state_bincode: Vec::new(),
        },
    );
    let cloned = with_empty.clone();
    let d_before = cloned.state_digest();
    let mutated = actor.apply(
        with_empty.clone(),
        ShardWalEvent::LinearizableSlotCommitted {
            epoch: 1,
            fence,
            seq: 2,
            origin_seq: 2,
            max_stamp: val2.stamp,
            key: b"k".to_vec(),
            as_of_ts_ms: 101,
            state_bincode: val2.encode_bincode(),
        },
    );
    let coord_rs = fs::read_to_string("src/cluster/actor/coordinator_actor.rs").unwrap_or_default();
    let shard_rs = fs::read_to_string("src/cluster/actor/shard_actor.rs").unwrap_or_default();
    let consensus_rs = fs::read_to_string("src/cluster/actor/consensus.rs").unwrap_or_default();
    let slot_ref_commit_and_slim_state_ok = unknown.committed_seq() == 0
        && !unknown.data().entries.contains_key(b"unk".as_slice())
        && with_empty.state_digest() == with_full.state_digest()
        && after_dup.state_digest() == with_empty.state_digest()
        && consensus_rs.contains("pending_accepted: Option<Box<(SlotId, CommittedKeyState)>>")
        && consensus_rs.contains("recent_tokens: Option<Box<Vec<CommittedTokenRecord>>>")
        && shard_rs.contains("HashMap<Box<[u8]>, ReplicaStamp, FxBuildHasher>")
        && shard_rs.contains("HashMap<Box<[u8]>, LinearizableKeyState, FxBuildHasher>")
        && coord_rs.contains("state_bincode.is_empty()");

    // 3. Unified single-copy ShardReadFastView checks + clone isolation.
    let unified_fast_view_ok = cloned.state_digest() == d_before
        && mutated.state_digest() != d_before
        && cloned.data().entries.get(b"k".as_slice()).map(|e| &e.value)
            == Some(&DataValue::Bytes(b"payload".to_vec()))
        && shard_rs.contains("inner: Arc<RwLock<ShardData>>")
        && shard_rs.contains("seq.fetch_add(1, Ordering::AcqRel);")
        && shard_rs.contains("fn drop(&mut self)")
        && shard_rs.contains("seqlock: None")
        && shard_rs.contains("data: RwLock<Option<Arc<RwLock<ShardData>>>>");

    // 4. --actor_wal_mode fail-closed CLI validation.
    let reject_cases: &[&[&str]] = &[
        &["--cluster_mode", "actor", "--actor_ephemeral_memory", "--actor_wal_mode", "shared"],
        &["--cluster_mode", "actor", "--actor_ephemeral_memory", "--actor_wal_mode", "per-stream"],
        &["--cluster_mode", "single", "--actor_wal_mode", "shared"],
        &["--cluster_mode", "raft", "--actor_wal_mode", "shared"],
    ];
    let actor_wal_mode_cli_ok = reject_cases.iter().all(|args| {
        Command::new(HOMEKV_BIN)
            .args(*args)
            .output()
            .map_or(false, |o| !o.status.success())
    });

    format!(
        "{{:surface \"memory-and-consensus\" :ephemeral-store-bounded-ok {} \
          :slot-ref-commit-and-slim-state-ok {} :unified-fast-view-ok {} \
          :actor-wal-mode-cli-ok {} :shared-wal-batch-and-gc-ok false \
          :shared-wal-r3-zero-mut-ok false :default-per-stream-compat-ok false \
          :axl-macro-parity-ok false :bench-jsons-count 0 :docs-and-roadmap-ok false \
          :cargo-version-100 {} :lock-package-count {} :parking-lot-count {} \
          :dp-series-count {} :actor-series-count {} :vopr-base-mutations-len {} \
          :formal-total {} :protected-modules-present {} :pinned-requirements-matched {}}}",
        edn_bool(ephemeral_store_bounded_ok),
        edn_bool(slot_ref_commit_and_slim_state_ok),
        edn_bool(unified_fast_view_ok),
        edn_bool(actor_wal_mode_cli_ok),
        edn_bool(sf.cargo_version_100),
        sf.lock_package_count,
        sf.parking_lot_count,
        sf.dp_series_count,
        sf.actor_series_count,
        sf.vopr_base_mutations_len,
        sf.formal_total,
        sf.protected_modules_present,
        sf.pinned_requirements_matched,
    )
}

fn probe_shared_wal_and_boundaries(sf: &SharedFacts) -> String {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio rt");

    let default_per_stream_compat_ok =
        ActorWalConfig::new("/tmp/dummy-compat").layout == ActorWalLayout::PerStream;

    // 1. Group commit + cross-stream GC + gc_floor.bin + auto-detect restart.
    let shared_wal_batch_and_gc_ok = rt.block_on(async {
        let gc_dir = TempDir::new("batch");
        let Ok(store) = ActorWalStore::open(
            ActorWalConfig::new(gc_dir.path())
                .with_layout(ActorWalLayout::SharedLog)
                .with_fsync(true),
        ) else {
            return false;
        };
        let mut tasks = Vec::new();
        for s in 0..16u16 {
            let st = store.clone();
            tasks.push(tokio::spawn(async move {
                let id = shard_persistence_id(1, s);
                for r in 0..3u64 {
                    let ev = EncodedEvent {
                        manifest: ShardWalEvent::MANIFEST.into(),
                        schema_version: SchemaVersion::new(1),
                        payload: vec![(s as u8).wrapping_add(r as u8); 40],
                    };
                    st.append(&id, SeqNo::new(r), vec![ev]).await.unwrap();
                }
            }));
        }
        for t in tasks {
            if t.await.is_err() {
                return false;
            }
        }
        let stats = store.stats();
        let batched = store.shared_fsyncs() < stats.wal_appends
            && store.shared_fsyncs() == store.shared_batches_written()
            && count_named_files(gc_dir.path(), "meta.bin") == 0;
        drop(store);

        let seg_dir = TempDir::new("gc");
        let id_a = shard_persistence_id(1, 0);
        let id_b = shard_persistence_id(1, 1);
        let Ok(store) = ActorWalStore::open(
            ActorWalConfig::new(seg_dir.path())
                .with_layout(ActorWalLayout::SharedLog)
                .with_fsync(true)
                .with_segment_max_bytes(220),
        ) else {
            return false;
        };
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
        let _ = store.append(&id_a, SeqNo::ZERO, vec![mk_ev(1)]).await;
        let _ = store.append(&id_b, SeqNo::ZERO, vec![mk_ev(2)]).await;
        let _ = store.append(&id_a, SeqNo::new(1), vec![mk_ev(3)]).await;
        let _ = store.append(&id_b, SeqNo::new(1), vec![mk_ev(4)]).await;
        let sdir = seg_dir.path().join("shared_wal");
        let seg0 = sdir.join("wal_0000000000000000.log");
        let seg1 = sdir.join("wal_0000000000000001.log");
        if !(seg0.exists() && seg1.exists()) {
            return false;
        }
        let _ = store.save(&id_a, SeqNo::new(1), mk_snap()).await;
        if store.compact_before_snapshot(&id_a).unwrap_or(true) || !seg0.exists() {
            return false;
        }
        let _ = store.save(&id_b, SeqNo::new(1), mk_snap()).await;
        if !store.compact_before_snapshot(&id_a).unwrap_or(false) || seg0.exists() {
            return false;
        }
        let gf_ok = fs::read(sdir.join("gc_floor.bin"))
            .map_or(false, |b| b.len() >= 8 && &b[..8] == GC_FLOOR_MAGIC);
        drop(store);
        let Ok(reopened) = ActorWalStore::open(ActorWalConfig::new(seg_dir.path())) else {
            return false;
        };
        let autodetect = reopened.layout() == ActorWalLayout::SharedLog
            && reopened
                .read(&id_a, SeqNo::ZERO, NonZeroUsize::new(4).unwrap())
                .await
                .map_or(false, |v| v.len() == 1 && v[0].seq_no == SeqNo::new(1))
            && reopened
                .read(&id_b, SeqNo::ZERO, NonZeroUsize::new(4).unwrap())
                .await
                .map_or(false, |v| v.len() == 1 && v[0].seq_no == SeqNo::new(1));
        batched && gf_ok && autodetect
    });

    // 2. R3 matrix + hkvwal zero-mutation parity.
    let shared_wal_r3_zero_mut_ok = {
        let mk_2seg = |tag: &str| -> Option<(TempDir, PathBuf, PathBuf, PathBuf)> {
            let td = TempDir::new(tag);
            let st = ActorWalStore::open(
                ActorWalConfig::new(td.path())
                    .with_layout(ActorWalLayout::SharedLog)
                    .with_fsync(true)
                    .with_segment_max_bytes(160),
            )
            .ok()?;
            let id = shard_persistence_id(1, 0);
            let mk_ev = |b: u8| EncodedEvent {
                manifest: ShardWalEvent::MANIFEST.into(),
                schema_version: SchemaVersion::new(1),
                payload: vec![b; 48],
            };
            rt.block_on(async {
                st.append(&id, SeqNo::ZERO, vec![mk_ev(1)]).await.ok()?;
                st.append(&id, SeqNo::new(1), vec![mk_ev(2)]).await.ok()
            })?;
            let sd = td.path().join("shared_wal");
            let s0 = sd.join("wal_0000000000000000.log");
            let s1 = sd.join("wal_0000000000000001.log");
            if !(s0.exists() && s1.exists()) {
                return None;
            }
            drop(st);
            Some((td, sd, s0, s1))
        };

        let check_corrupt = |td: &TempDir| -> bool {
            let before = snapshot_dir_tree(td.path());
            let ok_v = matches!(run_hkvwal(td.path(), "actor", "verify"), Some((2, v)) if v["status"] == "corrupt");
            let ok_i = matches!(run_hkvwal(td.path(), "actor", "inspect"), Some((0, v)) if v["status"] == "corrupt");
            let no_mut = snapshot_dir_tree(td.path()) == before;
            let open_fails = ActorWalStore::open(ActorWalConfig::new(td.path())).is_err();
            ok_v && ok_i && no_mut && open_fails
        };

        let mut all_ok = true;
        // Healthy + newest torn tail
        if let Some((td, _, _, s1)) = mk_2seg("r3-ok") {
            let before = snapshot_dir_tree(td.path());
            all_ok &= matches!(run_hkvwal(td.path(), "auto", "verify"), Some((0, v)) if v["status"] == "ok" && v["layout"] == "shared_log");
            all_ok &= snapshot_dir_tree(td.path()) == before;
            let mut d = fs::read(&s1).unwrap_or_default();
            d.extend_from_slice(b"HKVASW");
            let _ = fs::write(&s1, &d);
            let before_t = snapshot_dir_tree(td.path());
            all_ok &= matches!(run_hkvwal(td.path(), "auto", "verify"), Some((0, v)) if v["status"] == "torn_tail");
            all_ok &= snapshot_dir_tree(td.path()) == before_t;
        } else {
            all_ok = false;
        }
        // Sealed torn
        if let Some((td, _, s0, _)) = mk_2seg("r3-sealed") {
            let mut d = fs::read(&s0).unwrap_or_default();
            d.extend_from_slice(b"HKVASW");
            let _ = fs::write(&s0, &d);
            all_ok &= check_corrupt(&td);
        } else {
            all_ok = false;
        }
        // Checksum flip
        if let Some((td, _, _, s1)) = mk_2seg("r3-cksum") {
            let mut d = fs::read(&s1).unwrap_or_default();
            if let Some(last) = d.last_mut() {
                *last ^= 0x55;
            }
            let _ = fs::write(&s1, &d);
            all_ok &= check_corrupt(&td);
        } else {
            all_ok = false;
        }
        // Segment gap
        if let Some((td, sd, _, s1)) = mk_2seg("r3-gap") {
            let _ = fs::rename(&s1, sd.join("wal_0000000000000002.log"));
            all_ok &= check_corrupt(&td);
        } else {
            all_ok = false;
        }
        // Mixed root
        if let Some((td, _, _, _)) = mk_2seg("r3-mixed") {
            let st = td.path().join("streams").join("00").join("0000000000000000_0");
            let _ = fs::create_dir_all(&st);
            let _ = fs::write(st.join("wal_0000000000000000.log"), b"HKVAWL01");
            all_ok &= check_corrupt(&td);
        } else {
            all_ok = false;
        }
        // Symlink + uppercase + unexpected
        #[cfg(unix)]
        if let Some((td, sd, _, _)) = mk_2seg("r3-sym") {
            let _ = std::os::unix::fs::symlink("/dev/null", sd.join("wal_0000000000000002.log"));
            all_ok &= check_corrupt(&td);
        }
        if let Some((td, sd, _, s1)) = mk_2seg("r3-up") {
            let _ = fs::rename(&s1, sd.join("wal_000000000000000A.log"));
            all_ok &= check_corrupt(&td);
        } else {
            all_ok = false;
        }
        if let Some((td, sd, _, _)) = mk_2seg("r3-unexp") {
            let _ = fs::write(sd.join("rogue.bin"), b"junk");
            all_ok &= check_corrupt(&td);
        } else {
            all_ok = false;
        }
        // Duplicate ID & conflicting registration
        let td_dup = TempDir::new("r3-dup");
        let sd_dup = td_dup.path().join("shared_wal");
        let _ = fs::create_dir_all(&sd_dup);
        let _ = fs::write(
            sd_dup.join("wal_0000000000000000.log"),
            encode_shared_frame(&[(0, "homekv.actor.shard", "1:0"), (1, "homekv.actor.shard", "1:0")]),
        );
        all_ok &= check_corrupt(&td_dup);

        let td_conf = TempDir::new("r3-conf");
        let sd_conf = td_conf.path().join("shared_wal");
        let _ = fs::create_dir_all(&sd_conf);
        let _ = fs::write(
            sd_conf.join("wal_0000000000000000.log"),
            encode_shared_frame(&[(0, "homekv.actor.shard", "1:0"), (0, "homekv.actor.shard", "1:1")]),
        );
        all_ok &= check_corrupt(&td_conf);

        all_ok
    };

    let axl_paths = [
        Path::new("symbolics/axl/actor_write_amp_defer.axl"),
        Path::new("symbolics/axl/actor_write_amp_deny.axl"),
        Path::new("symbolics/axl/actor_write_amp_allow.axl"),
    ];
    let axl_macro_parity_ok = if axl_paths.iter().any(|p| p.exists()) {
        match (
            extract_macro_sha256(axl_paths[0]),
            extract_macro_sha256(axl_paths[1]),
            extract_macro_sha256(axl_paths[2]),
        ) {
            (Some(a), Some(b), Some(c)) => a == b && b == c,
            _ => false,
        }
    } else {
        [
            "symbolics/models/dsl/actor_write_amp.lisp",
            "symbolics/models/actor_write_amp.edn",
            "symbolics/dsl/axiom_migration_defer.edn",
            "symbolics/dsl/axiom_migration_deny.edn",
            "symbolics/dsl/axiom_migration_allow.edn",
        ]
        .iter()
        .all(|p| fs::metadata(p).is_ok_and(|m| m.is_file() && m.len() > 0))
            && fs::read_to_string("symbolics/models/actor_write_amp.edn")
                .is_ok_and(|s| s.contains(":id \"homekv/actor-write-amp-contracts\""))
    };

    let bench_jsons_count = fs::read_dir("benchmarks/results")
        .map(|rd| {
            rd.flatten()
                .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("json"))
                .count()
        })
        .unwrap_or(0);

    let roadmap = fs::read_to_string("docs/roadmap.md").unwrap_or_default();
    let docs_and_roadmap_ok = roadmap.matches("— `Verified`").count() == 6
        && Path::new("specs/0018-actor-write-amp-and-shared-wal/requirements.md").exists()
        && Path::new("specs/0018-actor-write-amp-and-shared-wal/design.md").exists()
        && Path::new("specs/0018-actor-write-amp-and-shared-wal/tasks.md").exists()
        && Path::new("specs/0018-actor-write-amp-and-shared-wal/verification.md").exists();

    let _ = NonZeroU64::new(1);

    format!(
        "{{:surface \"shared-wal-and-boundaries\" :ephemeral-store-bounded-ok false \
          :slot-ref-commit-and-slim-state-ok false :unified-fast-view-ok false \
          :actor-wal-mode-cli-ok false :shared-wal-batch-and-gc-ok {} \
          :shared-wal-r3-zero-mut-ok {} :default-per-stream-compat-ok {} \
          :axl-macro-parity-ok {} :bench-jsons-count {} :docs-and-roadmap-ok {} \
          :cargo-version-100 {} :lock-package-count {} :parking-lot-count {} \
          :dp-series-count {} :actor-series-count {} :vopr-base-mutations-len {} \
          :formal-total {} :protected-modules-present {} :pinned-requirements-matched {}}}",
        edn_bool(shared_wal_batch_and_gc_ok),
        edn_bool(shared_wal_r3_zero_mut_ok),
        edn_bool(default_per_stream_compat_ok),
        edn_bool(axl_macro_parity_ok),
        bench_jsons_count,
        edn_bool(docs_and_roadmap_ok),
        edn_bool(sf.cargo_version_100),
        sf.lock_package_count,
        sf.parking_lot_count,
        sf.dp_series_count,
        sf.actor_series_count,
        sf.vopr_base_mutations_len,
        sf.formal_total,
        sf.protected_modules_present,
        sf.pinned_requirements_matched,
    )
}

#[test]
fn nomos_actor_write_amp_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let sf = inspect_shared_facts();
    let rows = vec![
        probe_memory_and_consensus(&sf),
        probe_shared_wal_and_boundaries(&sf),
    ];
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("actor_write_amp.edn"), body)
        .expect("write actor_write_amp.edn");
}
