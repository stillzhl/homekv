#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

use std::collections::BTreeMap;
use std::fs;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use homekv::cluster::actor::consensus::Ballot;
use homekv::cluster::actor::persistence::{
    shard_persistence_id, ActorCheckpointEngine, ActorWalConfig, ActorWalLayout, ActorWalStore,
    ShardDurableSnapshot,
};
use homekv::cluster::actor::replication::{ReplicaStamp, ShardReplicaSnapshot};
use homekv::cluster::actor::wal_inspect::{inspect_actor_wal_dir, ActorWalVerifyStatus};
use homekv::cluster::actor::ActorClusterMetricsSnapshot;
use homekv::cluster::sim::VoprBugMutation;
use homekv::data_model::{DataValue, DedupTable, EntryRecord};
use homekv::data_plane_runtime::DataPlaneV2MetricsSnapshot;
use homekv::storage::{
    blob_segment_file_name, inspect_sst_kvs_dir_read_only, sst_table_file_name, KvWriteOp,
    SstEntryValue, SstKvsVerifyStatus, TieredKvEngine, TieredSstKvs, TieredSstKvsConfig,
    BLOB_DIR_NAME, BLOB_MAGIC, MANIFEST_FILE_NAME, SST_DIR_NAME, SST_FOOTER_LEN,
};
use serde_json::Value;
use tellus::{EncodedSnapshot, SchemaVersion, SeqNo, SnapshotStore, Versioned};

const HOMEKV_BIN: &str = env!("CARGO_BIN_EXE_homekv");
const HKVWAL_BIN: &str = env!("CARGO_BIN_EXE_hkvwal");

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
        let path = std::env::temp_dir().join(format!("nomos-ts-{prefix}-{pid}-{nanos}-{seq}"));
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

fn sha256_hex_file(path: &Path) -> Option<String> {
    let out = Command::new("sha256sum").arg(path).output().ok()?;
    if !out.status.success() {
        return None;
    }
    let s = String::from_utf8_lossy(&out.stdout);
    s.split_whitespace().next().map(|h| h.to_ascii_lowercase())
}

fn git_blob_sha1(path: &Path) -> Option<String> {
    let bytes = fs::read(path).ok()?;
    let mut header = format!("blob {}\0", bytes.len()).into_bytes();
    header.extend_from_slice(&bytes);
    Some(sha1_hex(&header))
}

fn extract_macro_sha1(path: &Path) -> Option<String> {
    let bytes = fs::read(path).ok()?;
    let needle = b"(deftiered-sst-kvs-harness ";
    let idx = bytes.windows(needle.len()).position(|w| w == needle)?;
    Some(sha1_hex(&bytes[..idx]))
}

fn tree_snapshot(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut map = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let Ok(rd) = fs::read_dir(&cur) else { continue };
        for entry in rd.flatten() {
            let p = entry.path();
            let rel = p.strip_prefix(root).unwrap().to_string_lossy().to_string();
            let Ok(m) = fs::symlink_metadata(&p) else { continue };
            if m.file_type().is_symlink() {
                map.insert(rel, b"symlink".to_vec());
            } else if m.file_type().is_dir() {
                map.insert(rel, b"dir".to_vec());
                stack.push(p);
            } else if let Ok(b) = fs::read(&p) {
                map.insert(rel, b);
            }
        }
    }
    map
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
    let sst_kvs = fs::read_to_string("src/storage/sst_kvs.rs").unwrap_or_default();
    let persistence = fs::read_to_string("src/cluster/actor/persistence.rs").unwrap_or_default();
    let parking_lot_count = parking_lot_lock
        + sst_kvs.matches("parking_lot").count()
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

fn probe_engine_and_integrity(sf: &SharedFacts) -> String {
    let kv_sep_and_compaction_ok = (|| -> bool {
        let td = TempDir::new("merge");
        let Ok(st) = TieredSstKvs::open(
            TieredSstKvsConfig::new(td.path())
                .with_fsync(false)
                .with_kv_sep_threshold_bytes(128)
                .with_l0_compaction_trigger(3),
        ) else {
            return false;
        };
        let big = vec![b'K'; 2048];
        let Ok((w1, ptrs)) = st.commit_delta(
            vec![
                KvWriteOp::Separate {
                    key: b"big".to_vec(),
                    meta: b"m".to_vec(),
                    value: big.clone(),
                    version_or_stamp: 1,
                },
                KvWriteOp::Inline {
                    key: b"sm".to_vec(),
                    meta: b"m".to_vec(),
                    bytes: b"tiny".to_vec(),
                },
            ],
            1,
            "m".into(),
            1,
            Vec::new(),
            None,
        ) else {
            return false;
        };
        let Some(&ptr) = ptrs.get(&b"big".to_vec()) else {
            return false;
        };
        if st
            .commit_delta(
                vec![KvWriteOp::KeepPtr {
                    key: b"big".to_vec(),
                    meta: b"m".to_vec(),
                    ptr,
                }],
                2,
                "m".into(),
                1,
                Vec::new(),
                None,
            )
            .is_err()
        {
            return false;
        }
        if st
            .commit_delta(
                vec![KvWriteOp::Tombstone {
                    key: b"sm".to_vec(),
                    meta: b"d".to_vec(),
                }],
                3,
                "m".into(),
                1,
                Vec::new(),
                None,
            )
            .is_err()
        {
            return false;
        }
        let s = st.stats();
        let Ok(Some(e)) = st.get(b"big") else {
            return false;
        };
        let ok_ptr = matches!(e.value, SstEntryValue::Separated(p) if p == ptr);
        w1 >= 2048
            && s.l0_count == 0
            && s.l1_count == 1
            && s.compactions_run == 1
            && s.blob_bytes_rewritten_compaction == 0
            && ok_ptr
            && st.read_blob(&ptr, b"big").ok().as_deref() == Some(big.as_slice())
    })();

    let gc_drains_l0_no_resurrect_ok = (|| -> bool {
        let td = TempDir::new("gc");
        let Ok(st) = TieredSstKvs::open(
            TieredSstKvsConfig::new(td.path())
                .with_fsync(false)
                .with_kv_sep_threshold_bytes(128)
                .with_l0_compaction_trigger(8),
        ) else {
            return false;
        };
        let _ = st.commit_delta(
            vec![
                KvWriteOp::Separate {
                    key: b"live".to_vec(),
                    meta: b"m".to_vec(),
                    value: vec![1; 1024],
                    version_or_stamp: 1,
                },
                KvWriteOp::Separate {
                    key: b"dead1".to_vec(),
                    meta: b"m".to_vec(),
                    value: vec![2; 1024],
                    version_or_stamp: 1,
                },
                KvWriteOp::Separate {
                    key: b"dead2".to_vec(),
                    meta: b"m".to_vec(),
                    value: vec![3; 1024],
                    version_or_stamp: 1,
                },
            ],
            1,
            "m".into(),
            1,
            Vec::new(),
            None,
        );
        let _ = st.force_compact_l0();
        let _ = st.seal_active_blob_segment();
        let _ = st.commit_delta(
            vec![
                KvWriteOp::Tombstone {
                    key: b"dead1".to_vec(),
                    meta: b"t".to_vec(),
                },
                KvWriteOp::Tombstone {
                    key: b"dead2".to_vec(),
                    meta: b"t".to_vec(),
                },
            ],
            2,
            "m".into(),
            1,
            Vec::new(),
            None,
        );
        st.stats().gc_runs >= 1
            && !td
                .path()
                .join(BLOB_DIR_NAME)
                .join(blob_segment_file_name(0))
                .exists()
            && matches!(st.get(b"dead1"), Ok(None))
            && matches!(st.get(b"dead2"), Ok(None))
            && matches!(st.get(b"live"), Ok(Some(_)))
    })();

    let r3_integrity_zero_mut_ok = (|| -> bool {
        let td = TempDir::new("r3");
        let Ok(st) = TieredSstKvs::open(
            TieredSstKvsConfig::new(td.path()).with_fsync(false),
        ) else {
            return false;
        };
        if st
            .commit_delta(
                vec![KvWriteOp::Separate {
                    key: b"k".to_vec(),
                    meta: b"m".to_vec(),
                    value: vec![9; 512],
                    version_or_stamp: 1,
                }],
                1,
                "m".into(),
                1,
                Vec::new(),
                None,
            )
            .is_err()
        {
            return false;
        }
        let m = st.manifest();
        let sst_path = td
            .path()
            .join(SST_DIR_NAME)
            .join(sst_table_file_name(m.l0_tables[0].sst_id));
        let blob_path = td.path().join(BLOB_DIR_NAME).join(blob_segment_file_name(0));
        let mnf_path = td.path().join(MANIFEST_FILE_NAME);
        drop(st);

        let before = tree_snapshot(td.path());
        let ok_out = Command::new(HKVWAL_BIN)
            .args(["--engine", "actor", "verify", td.path().to_str().unwrap()])
            .output()
            .ok();
        let clean_ok = ok_out.is_some_and(|o| o.status.code() == Some(0))
            && tree_snapshot(td.path()) == before;

        let orig_b = fs::read(&blob_path).unwrap_or_default();
        let mut torn = orig_b.clone();
        torn.extend_from_slice(&BLOB_MAGIC[..4]);
        let _ = fs::write(&blob_path, &torn);
        let before_t = tree_snapshot(td.path());
        let torn_ok = inspect_sst_kvs_dir_read_only(td.path())
            .is_ok_and(|r| r.status == SstKvsVerifyStatus::TornTail)
            && Command::new(HKVWAL_BIN)
                .args(["--engine", "actor", "verify", td.path().to_str().unwrap()])
                .output()
                .ok()
                .is_some_and(|o| o.status.code() == Some(0))
            && tree_snapshot(td.path()) == before_t;
        let _ = fs::write(&blob_path, &orig_b);

        let orig_m = fs::read(&mnf_path).unwrap_or_default();
        let mut bad_m = orig_m.clone();
        if let Some(last) = bad_m.last_mut() {
            *last ^= 0x01;
        }
        let _ = fs::write(&mnf_path, &bad_m);
        let before_m = tree_snapshot(td.path());
        let mnf_bad = Command::new(HKVWAL_BIN)
            .args(["--engine", "actor", "verify", td.path().to_str().unwrap()])
            .output()
            .ok()
            .is_some_and(|o| o.status.code() == Some(2))
            && tree_snapshot(td.path()) == before_m;
        let _ = fs::write(&mnf_path, &orig_m);

        let orig_s = fs::read(&sst_path).unwrap_or_default();
        let mut bad_s = orig_s.clone();
        if let Some(last) = bad_s.last_mut() {
            *last ^= 0x01;
        }
        let _ = fs::write(&sst_path, &bad_s);
        let sst_bad = inspect_sst_kvs_dir_read_only(td.path())
            .is_ok_and(|r| r.status == SstKvsVerifyStatus::Corrupt);
        let _ = fs::write(&sst_path, &orig_s);

        clean_ok && torn_ok && mnf_bad && sst_bad
    })();

    let cold_eviction_hydration_ok = (|| -> bool {
        let td = TempDir::new("evict");
        let Ok(mut eng) = TieredKvEngine::open(
            TieredSstKvsConfig::new(td.path())
                .with_fsync(false)
                .with_kv_sep_threshold_bytes(128)
                .with_hot_memory_budget_bytes(Some(256)),
        ) else {
            return false;
        };
        let big = vec![b'V'; 2048];
        eng.put(b"a".to_vec(), DataValue::Bytes(big.clone()), 5, Some(500), 9);
        eng.put(b"b".to_vec(), DataValue::Bytes(b"sm".to_vec()), 1, None, 10);
        eng.put(b"c".to_vec(), DataValue::Int64(42), 1, None, 11);
        let dirty_kept = !eng.entry_is_cold(b"a");
        if eng.flush(1).is_err() {
            return false;
        }
        let evicted_ok = eng.entry_is_cold(b"a")
            && !eng.entry_is_cold(b"b")
            && !eng.entry_is_cold(b"c")
            && eng.entry_meta(b"a") == Some((5, Some(500), 9, false))
            && matches!(eng.get(b"a", 100), Ok(Some(DataValue::Bytes(ref v))) if v == &big)
            && matches!(eng.get(b"a", 500), Ok(None))
            && matches!(eng.scan(Bound::Unbounded, Bound::Unbounded, 10, 100), Ok(ref v) if v.len() == 3);
        let blob_path = td.path().join(BLOB_DIR_NAME).join(blob_segment_file_name(0));
        let mut raw = fs::read(&blob_path).unwrap_or_default();
        if let Some(last) = raw.last_mut() {
            *last ^= 0xFF;
        }
        let _ = fs::write(&blob_path, &raw);
        let corrupt_fail_closed = eng.get(b"a", 100).is_err();
        dirty_kept && evicted_ok && corrupt_fail_closed
    })();

    let footer_53b_and_overflow_guard_ok = SST_FOOTER_LEN == 53
        && (|| -> bool {
            let td = TempDir::new("ovf");
            let Ok(st) = TieredSstKvs::open(
                TieredSstKvsConfig::new(td.path()).with_fsync(false),
            ) else {
                return false;
            };
            let _ = st.commit_delta(
                vec![KvWriteOp::Separate {
                    key: b"k".to_vec(),
                    meta: b"m".to_vec(),
                    value: vec![1; 256],
                    version_or_stamp: 1,
                }],
                1,
                "m".into(),
                1,
                Vec::new(),
                None,
            );
            st.read_blob(
                &homekv::storage::BlobPtr {
                    segment_id: 0,
                    offset: u64::MAX - 4,
                    value_len: 256,
                    value_xxh3: 0,
                },
                b"k",
            )
            .is_err()
        })();

    format!(
        "{{:surface \"engine-and-integrity\" :kv-sep-and-compaction-ok {} \
          :gc-drains-l0-no-resurrect-ok {} :r3-integrity-zero-mut-ok {} \
          :cold-eviction-hydration-ok {} :footer-53b-and-overflow-guard-ok {} \
          :actor-sst-kvs-contracts-ok false :default-atomic-snapshot-compat-ok false \
          :checkpoint-cli-fail-closed-ok false :axl-macro-parity-ok false \
          :prior-bench-jsons-count 0 :spec0020-bench-jsons-ok false \
          :spec0020-bench-jsons-count 0 :docs-and-adr0006-ok false \
          :cargo-version-100 {} :lock-package-count {} :parking-lot-count {} \
          :dp-series-count {} :actor-series-count {} :vopr-base-mutations-len {} \
          :formal-total {} :protected-modules-present {} :pinned-requirements-matched {}}}",
        edn_bool(kv_sep_and_compaction_ok),
        edn_bool(gc_drains_l0_no_resurrect_ok),
        edn_bool(r3_integrity_zero_mut_ok),
        edn_bool(cold_eviction_hydration_ok),
        edn_bool(footer_53b_and_overflow_guard_ok),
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

fn probe_actor_bench_and_boundaries(sf: &SharedFacts) -> String {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    let actor_sst_kvs_contracts_ok = rt.block_on(async {
        let td = TempDir::new("actor-sst");
        let id = shard_persistence_id(1, 3);
        let Ok(store) = ActorWalStore::open(
            ActorWalConfig::new(td.path())
                .with_layout(ActorWalLayout::SharedLog)
                .with_checkpoint_engine(ActorCheckpointEngine::tiered_default())
                .with_fsync(false),
        ) else {
            return false;
        };
        let rep = ShardReplicaSnapshot {
            logical_clock_ms: 10,
            max_stamp: ReplicaStamp {
                hlc_ts_ms: 10,
                origin_node_id: 1,
                origin_seq: 1,
            },
            entries: vec![(
                b"bigkey".to_vec(),
                ReplicaStamp {
                    hlc_ts_ms: 10,
                    origin_node_id: 1,
                    origin_seq: 1,
                },
                Some(EntryRecord {
                    value: DataValue::Bytes(vec![b'Q'; 1024]),
                    version: 1,
                    expires_at_ms: None,
                }),
            )],
            fence_ballot: Ballot::default(),
            committed_seq: 1,
            linearizable_keys: Vec::new(),
            dedup: DedupTable::default(),
        };
        let durable = ShardDurableSnapshot {
            epoch: 1,
            origin_seq: 1,
            next_slot_seq: 1,
            committed_seq: 1,
            promised_fence: Ballot::default(),
            persisted_event_count: 1,
            replica_snapshot_bincode: bincode::serialize(&rep).unwrap(),
        };
        let payload = bincode::serialize(&durable).unwrap();
        let snap = EncodedSnapshot {
            manifest: ShardDurableSnapshot::MANIFEST.into(),
            schema_version: SchemaVersion::new(1),
            payload: payload.clone(),
        };
        if store.save(&id, SeqNo::ZERO, snap.clone()).await.is_err() {
            return false;
        }
        let w1 = store.sst_kvs_stats().blob_bytes_written;
        if store.save(&id, SeqNo::ZERO, snap).await.is_err() {
            return false;
        }
        let w2 = store.sst_kvs_stats().blob_bytes_written;
        let loaded = store.load(&id).await.ok().flatten();
        drop(store);
        let auto = ActorWalStore::open(ActorWalConfig::new(td.path()).with_fsync(false)).ok();
        let auto_ok = auto.is_some_and(|s| s.layout() == ActorWalLayout::SharedLog);
        let inspect_ok = inspect_actor_wal_dir(td.path())
            .is_ok_and(|r| r.status == ActorWalVerifyStatus::Ok);
        w1 >= 1024
            && w2 == w1
            && loaded.is_some_and(|s| s.snapshot.payload == payload)
            && auto_ok
            && inspect_ok
    });

    let def_cfg = ActorWalConfig::new("/tmp/nomos-default-check");
    let default_atomic_snapshot_compat_ok = def_cfg.layout == ActorWalLayout::PerStream
        && def_cfg.checkpoint_engine == ActorCheckpointEngine::AtomicSnapshot;

    let checkpoint_cli_fail_closed_ok = [
        vec!["--cluster_mode", "single", "--actor_checkpoint_engine", "tiered-sst-kvs"],
        vec!["--cluster_mode", "raft", "--actor_checkpoint_engine", "tiered-sst-kvs"],
        vec!["--placement", "--actor_checkpoint_engine", "tiered-sst-kvs"],
        vec![
            "--cluster_mode",
            "actor",
            "--actor_ephemeral_memory",
            "--actor_checkpoint_engine",
            "tiered-sst-kvs",
        ],
        vec![
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/nomos-cli-unused",
            "--actor_kv_sep_threshold_bytes",
            "128",
        ],
        vec![
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/nomos-cli-unused",
            "--actor_checkpoint_engine",
            "tiered-sst-kvs",
            "--actor_kv_sep_threshold_bytes",
            "0",
        ],
        vec![
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/nomos-cli-unused",
            "--actor_checkpoint_engine",
            "tiered-sst-kvs",
            "--actor_hot_memory_budget_bytes",
            "0",
        ],
    ]
    .iter()
    .all(|args| {
        Command::new(HOMEKV_BIN)
            .args(args)
            .output()
            .is_ok_and(|o| !o.status.success())
    });

    let axl_paths = [
        Path::new("symbolics/axl/tiered_sst_kvs_defer.axl"),
        Path::new("symbolics/axl/tiered_sst_kvs_deny.axl"),
        Path::new("symbolics/axl/tiered_sst_kvs_allow.axl"),
    ];
    let axl_macro_parity_ok = if axl_paths.iter().any(|p| p.exists()) {
        match (
            extract_macro_sha1(axl_paths[0]),
            extract_macro_sha1(axl_paths[1]),
            extract_macro_sha1(axl_paths[2]),
        ) {
            (Some(a), Some(b), Some(c)) => a == b && b == c,
            _ => false,
        }
    } else {
        [
            "symbolics/models/dsl/tiered_sst_kvs.lisp",
            "symbolics/models/tiered_sst_kvs.edn",
            "symbolics/dsl/axiom_migration_defer.edn",
            "symbolics/dsl/axiom_migration_deny.edn",
            "symbolics/dsl/axiom_migration_allow.edn",
        ]
        .iter()
        .all(|p| fs::metadata(p).is_ok_and(|m| m.is_file() && m.len() > 0))
            && fs::read_to_string("symbolics/models/tiered_sst_kvs.edn")
                .is_ok_and(|s| s.contains(":id \"homekv/tiered-sst-kvs-contracts\""))
    };

    let prior_bench_jsons_count = fs::read_dir("benchmarks/results")
        .map(|rd| {
            rd.flatten()
                .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("json"))
                .count()
        })
        .unwrap_or(0);

    let report_md = fs::read_to_string("docs/v1-benchmark-report.md").unwrap_or_default();
    let expected_spec20 = [
        "benchmarks/results/spec-0020/v1-phase123-actor-write-amp-and-rss.json",
        "benchmarks/results/spec-0020/v1-phase123-cluster-scaling.json",
        "benchmarks/results/spec-0020/v1-phase123-range-scan-and-index.json",
    ];
    let spec0020_bench_jsons_count = fs::read_dir("benchmarks/results/spec-0020")
        .map(|rd| {
            rd.flatten()
                .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("json"))
                .count()
        })
        .unwrap_or(0);
    let spec0020_bench_jsons_ok = expected_spec20.iter().all(|rel| {
        let p = Path::new(rel);
        let Some(sha) = sha256_hex_file(p) else {
            return false;
        };
        let Ok(raw) = fs::read_to_string(p) else {
            return false;
        };
        let Ok(val) = serde_json::from_str::<Value>(&raw) else {
            return false;
        };
        val.get("authoritative_performance_result").and_then(Value::as_bool) == Some(false)
            && val
                .pointer("/host/non_authoritative_reasons")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty())
            && report_md.contains(&sha)
    });

    let adr6 = fs::read_to_string("docs/adr/0006-v1-hot-path-and-rust-evaluation.md")
        .unwrap_or_default();
    let roadmap = fs::read_to_string("docs/roadmap.md").unwrap_or_default();
    let docs_and_adr0006_ok = roadmap.matches("— `Verified`").count() == 6
        && adr6.contains("## Spec 0017 Addendum — Tunable Eventual Mode & Hot-Path Choices")
        && adr6.contains("## Spec 0018–0020 Addendum")
        && Path::new("specs/0020-tiered-sst-kvs-and-benchmarks/requirements.md").exists()
        && Path::new("specs/0020-tiered-sst-kvs-and-benchmarks/design.md").exists()
        && Path::new("specs/0020-tiered-sst-kvs-and-benchmarks/tasks.md").exists()
        && Path::new("specs/0020-tiered-sst-kvs-and-benchmarks/verification.md").exists();

    format!(
        "{{:surface \"actor-bench-and-boundaries\" :kv-sep-and-compaction-ok false \
          :gc-drains-l0-no-resurrect-ok false :r3-integrity-zero-mut-ok false \
          :cold-eviction-hydration-ok false :footer-53b-and-overflow-guard-ok false \
          :actor-sst-kvs-contracts-ok {} :default-atomic-snapshot-compat-ok {} \
          :checkpoint-cli-fail-closed-ok {} :axl-macro-parity-ok {} \
          :prior-bench-jsons-count {} :spec0020-bench-jsons-ok {} \
          :spec0020-bench-jsons-count {} :docs-and-adr0006-ok {} \
          :cargo-version-100 {} :lock-package-count {} :parking-lot-count {} \
          :dp-series-count {} :actor-series-count {} :vopr-base-mutations-len {} \
          :formal-total {} :protected-modules-present {} :pinned-requirements-matched {}}}",
        edn_bool(actor_sst_kvs_contracts_ok),
        edn_bool(default_atomic_snapshot_compat_ok),
        edn_bool(checkpoint_cli_fail_closed_ok),
        edn_bool(axl_macro_parity_ok),
        prior_bench_jsons_count,
        edn_bool(spec0020_bench_jsons_ok),
        spec0020_bench_jsons_count,
        edn_bool(docs_and_adr0006_ok),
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
fn nomos_tiered_sst_kvs_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let sf = inspect_shared_facts();
    let rows = vec![
        probe_engine_and_integrity(&sf),
        probe_actor_bench_and_boundaries(&sf),
    ];
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("tiered_sst_kvs.edn"), body)
        .expect("write tiered_sst_kvs.edn");
}
