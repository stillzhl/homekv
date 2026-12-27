#![cfg(feature = "cluster-actor")]

use std::collections::BTreeMap;
use std::fs;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use homekv::cluster::actor::{
    shard_persistence_id, ActorCheckpointEngine, ActorWalConfig, ActorWalLayout, ActorWalStore,
    ShardDurableSnapshot,
};
use homekv::data_model::DataValue;
use homekv::storage::{
    blob_segment_file_name, inspect_sst_kvs_dir_read_only, sst_table_file_name, KvWriteOp,
    SstKvsVerifyStatus, TieredKvEngine, TieredSstKvs, TieredSstKvsConfig, BLOB_DIR_NAME,
    BLOB_MAGIC, MANIFEST_FILE_NAME, SST_DIR_NAME, SST_FOOTER_LEN,
};
use tellus::{
    EncodedEvent, EncodedSnapshot, EventStore, SchemaVersion, SeqNo, SnapshotStore, Versioned,
};
use xxhash_rust::xxh3::xxh3_64;

fn temp_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let d = std::env::temp_dir().join(format!(
        "homekv-it-sst-kvs-{tag}-{}-{nanos}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&d);
    fs::create_dir_all(&d).unwrap();
    d
}

fn snapshot_tree_hashes(root: &Path) -> BTreeMap<String, Vec<u8>> {
    let mut map = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(cur) = stack.pop() {
        let mut ents: Vec<_> = fs::read_dir(&cur).unwrap().map(|e| e.unwrap()).collect();
        ents.sort_by_key(|e| e.file_name());
        for e in ents {
            let p = e.path();
            let rel = p.strip_prefix(root).unwrap().to_string_lossy().to_string();
            let m = fs::symlink_metadata(&p).unwrap();
            if m.file_type().is_symlink() {
                let tgt = fs::read_link(&p).unwrap();
                map.insert(rel, format!("symlink:{}", tgt.display()).into_bytes());
            } else if m.file_type().is_dir() {
                map.insert(rel, b"dir".to_vec());
                stack.push(p);
            } else {
                map.insert(rel, fs::read(&p).unwrap());
            }
        }
    }
    map
}

fn run_hkvwal(args: &[&str]) -> std::process::Output {
    let bin = env!("CARGO_BIN_EXE_hkvwal");
    Command::new(bin).args(args).output().unwrap()
}

fn run_homekv(args: &[&str]) -> std::process::Output {
    let bin = env!("CARGO_BIN_EXE_homekv");
    Command::new(bin).args(args).output().unwrap()
}

#[test]
fn hkvwal_zero_mutation_r3_corruption_matrix() {
    let dir = temp_dir("matrix");
    let cfg = TieredSstKvsConfig::new(&dir)
        .with_fsync(true)
        .with_kv_sep_threshold_bytes(128)
        .with_l0_compaction_trigger(8);
    let store = TieredSstKvs::open(cfg.clone()).unwrap();

    // Commit two blobs across seg 0 (sealed) and seg 1 (active).
    let val_a = vec![b'A'; 1024];
    let val_b = vec![b'B'; 1024];
    store
        .commit_delta(
            vec![KvWriteOp::Separate {
                key: b"alpha".to_vec(),
                meta: b"m".to_vec(),
                value: val_a,
                version_or_stamp: 1,
            }],
            1,
            "m".into(),
            1,
            Vec::new(),
            None,
        )
        .unwrap();
    store.seal_active_blob_segment().unwrap();
    store
        .commit_delta(
            vec![KvWriteOp::Separate {
                key: b"beta".to_vec(),
                meta: b"m".to_vec(),
                value: val_b,
                version_or_stamp: 2,
            }],
            2,
            "m".into(),
            1,
            Vec::new(),
            None,
        )
        .unwrap();
    let manifest = store.manifest();
    assert_eq!(manifest.l0_tables.len(), 2);
    let sst0_name = sst_table_file_name(manifest.l0_tables[0].sst_id);
    let sst0_path = dir.join(SST_DIR_NAME).join(&sst0_name);
    let blob0_path = dir.join(BLOB_DIR_NAME).join(blob_segment_file_name(0));
    let blob1_path = dir.join(BLOB_DIR_NAME).join(blob_segment_file_name(1));
    let mnf_path = dir.join(MANIFEST_FILE_NAME);
    drop(store);

    let orig_mnf = fs::read(&mnf_path).unwrap();
    let orig_sst0 = fs::read(&sst0_path).unwrap();
    let orig_blob0 = fs::read(&blob0_path).unwrap();
    let orig_blob1 = fs::read(&blob1_path).unwrap();

    // 1. Clean store -> ok, exit 0, zero bytes mutated.
    let before = snapshot_tree_hashes(&dir);
    let out = run_hkvwal(&["--engine", "actor", "verify", "--json", dir.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(0), "stdout={}", String::from_utf8_lossy(&out.stdout));
    assert!(String::from_utf8_lossy(&out.stdout).contains("\"ok\""));
    assert_eq!(snapshot_tree_hashes(&dir), before);

    // 2. Staging *.tmp -> ok, exit 0, zero bytes mutated.
    let tmp_file = dir.join(SST_DIR_NAME).join("sst_00000000000000ff.sst.tmp");
    fs::write(&tmp_file, b"partial").unwrap();
    let before = snapshot_tree_hashes(&dir);
    let out = run_hkvwal(&["--engine", "actor", "verify", "--json", dir.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(snapshot_tree_hashes(&dir), before);
    fs::remove_file(&tmp_file).unwrap();

    // 3. Newest unreferenced blob EOF torn tail -> torn_tail, exit 0, zero bytes mutated.
    let mut torn1 = orig_blob1.clone();
    torn1.extend_from_slice(&BLOB_MAGIC[..5]);
    fs::write(&blob1_path, &torn1).unwrap();
    let before = snapshot_tree_hashes(&dir);
    let out = run_hkvwal(&["--engine", "actor", "verify", "--json", dir.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&out.stdout).contains("\"torn_tail\""));
    assert_eq!(snapshot_tree_hashes(&dir), before);
    fs::write(&blob1_path, &orig_blob1).unwrap();

    // Helper: corrupt mutation must exit 2 on verify, 0 on inspect, and mutate 0 bytes!
    let check_corrupt = |label: &str| {
        let snap = snapshot_tree_hashes(&dir);
        let rep = inspect_sst_kvs_dir_read_only(&dir).unwrap();
        assert_eq!(rep.status, SstKvsVerifyStatus::Corrupt, "{label}: {rep:?}");
        let out_v = run_hkvwal(&["--engine", "actor", "verify", dir.to_str().unwrap()]);
        assert_eq!(out_v.status.code(), Some(2), "{label}: expected exit 2");
        let out_i = run_hkvwal(&["--engine", "actor", "inspect", dir.to_str().unwrap()]);
        assert_eq!(out_i.status.code(), Some(0), "{label}: inspect must exit 0");
        assert_eq!(snapshot_tree_hashes(&dir), snap, "{label}: hkvwal mutated disk!");
    };

    // 4. MANIFEST bitflip.
    let mut bad = orig_mnf.clone();
    let last = bad.len() - 1;
    bad[last] ^= 0x01;
    fs::write(&mnf_path, &bad).unwrap();
    check_corrupt("manifest-bitflip");
    fs::write(&mnf_path, &orig_mnf).unwrap();

    // 5. SST data block bitflip (just after 8-byte prefix).
    let mut bad = orig_sst0.clone();
    bad[10] ^= 0x01;
    fs::write(&sst0_path, &bad).unwrap();
    check_corrupt("sst-block-bitflip");
    fs::write(&sst0_path, &orig_sst0).unwrap();

    // 6. SST footer bitflip (last byte).
    let mut bad = orig_sst0.clone();
    let last = bad.len() - 1;
    bad[last] ^= 0x01;
    fs::write(&sst0_path, &bad).unwrap();
    check_corrupt("sst-footer-bitflip");
    fs::write(&sst0_path, &orig_sst0).unwrap();

    // 7. SST index and Bloom bitflips (derive offsets directly from 53 B footer).
    let flen = orig_sst0.len();
    let foff = flen - SST_FOOTER_LEN;
    let idx_off = u64::from_le_bytes(orig_sst0[foff + 20..foff + 28].try_into().unwrap()) as usize;
    let bloom_off = u64::from_le_bytes(orig_sst0[foff + 32..foff + 40].try_into().unwrap()) as usize;
    let mut bad = orig_sst0.clone();
    bad[idx_off + 1] ^= 0x01;
    fs::write(&sst0_path, &bad).unwrap();
    check_corrupt("sst-index-bitflip");
    let mut bad = orig_sst0.clone();
    bad[bloom_off + 1] ^= 0x01;
    fs::write(&sst0_path, &bad).unwrap();
    check_corrupt("sst-bloom-bitflip");
    fs::write(&sst0_path, &orig_sst0).unwrap();

    // 8. Missing referenced SST.
    fs::remove_file(&sst0_path).unwrap();
    check_corrupt("missing-sst");
    fs::write(&sst0_path, &orig_sst0).unwrap();

    // 9. Referenced blob bitflip & truncation.
    let mut bad = orig_blob0.clone();
    bad[24] ^= 0x01;
    fs::write(&blob0_path, &bad).unwrap();
    check_corrupt("ref-blob-bitflip");
    fs::write(&blob0_path, &orig_blob0[..orig_blob0.len() - 16]).unwrap();
    check_corrupt("ref-blob-trunc");
    fs::write(&blob0_path, &orig_blob0).unwrap();

    // 10. Sealed non-newest blob torn tail.
    let mut bad = orig_blob0.clone();
    bad.extend_from_slice(&BLOB_MAGIC[..4]);
    fs::write(&blob0_path, &bad).unwrap();
    check_corrupt("sealed-blob-torn-tail");
    fs::write(&blob0_path, &orig_blob0).unwrap();

    // 11. Oversize blob header (u32::MAX, rejected before allocation).
    let mut bad = orig_blob1.clone();
    bad.extend_from_slice(BLOB_MAGIC);
    bad.extend_from_slice(&u32::MAX.to_le_bytes());
    bad.extend_from_slice(&0u64.to_le_bytes());
    fs::write(&blob1_path, &bad).unwrap();
    check_corrupt("oversize-blob-header");
    fs::write(&blob1_path, &orig_blob1).unwrap();

    // 12. Missing referenced blob segment.
    fs::remove_file(&blob0_path).unwrap();
    check_corrupt("missing-blob");
    fs::write(&blob0_path, &orig_blob0).unwrap();

    // 13. Uppercase hex filename rejected.
    let upper = dir.join(SST_DIR_NAME).join("SST_00000000000000AB.sst");
    fs::write(&upper, b"HKVSST01").unwrap();
    check_corrupt("uppercase-hex-sst");
    fs::remove_file(&upper).unwrap();

    // 14. Symlink rejected without following.
    #[cfg(unix)]
    {
        let link = dir.join(BLOB_DIR_NAME).join("link_bad");
        std::os::unix::fs::symlink("/nonexistent-target", &link).unwrap();
        check_corrupt("symlink-entry");
        fs::remove_file(&link).unwrap();
    }

    // Also verify missing-referenced-blob check didn't hide xxh3 unused import.
    assert_eq!(xxh3_64(b"ok"), xxh3_64(b"ok"));

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn homekv_cli_rejects_invalid_checkpoint_engine_flags_fail_closed() {
    for args in [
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
            "/tmp/hkv-cli-check-unused",
            "--actor_kv_sep_threshold_bytes",
            "256",
        ],
        vec![
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/hkv-cli-check-unused",
            "--actor_checkpoint_engine",
            "tiered-sst-kvs",
            "--actor_kv_sep_threshold_bytes",
            "0",
        ],
        vec![
            "--cluster_mode",
            "actor",
            "--actor_data_dir",
            "/tmp/hkv-cli-check-unused",
            "--actor_checkpoint_engine",
            "tiered-sst-kvs",
            "--actor_hot_memory_budget_bytes",
            "0",
        ],
    ] {
        let out = run_homekv(&args);
        assert!(
            !out.status.success(),
            "expected non-zero exit for args={args:?}, stdout={}, stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[tokio::test]
async fn actor_wal_sst_kvs_next_seq_ahead_of_wal_fails_closed() {
    let dir = temp_dir("ahead");
    let id = shard_persistence_id(1, 0);
    let cfg = ActorWalConfig::new(&dir)
        .with_layout(ActorWalLayout::SharedLog)
        .with_checkpoint_engine(ActorCheckpointEngine::tiered_default())
        .with_fsync(false);
    let store = ActorWalStore::open(cfg.clone()).unwrap();
    store
        .append(
            &id,
            SeqNo::ZERO,
            vec![EncodedEvent {
                manifest: "homekv.actor.shard.event".into(),
                schema_version: SchemaVersion::new(1),
                payload: vec![1; 16],
            }],
        )
        .await
        .unwrap();
    store
        .save(
            &id,
            SeqNo::new(1),
            EncodedSnapshot {
                manifest: ShardDurableSnapshot::MANIFEST.into(),
                schema_version: SchemaVersion::new(1),
                payload: vec![7; 8],
            },
        )
        .await
        .unwrap();
    // Corrupt manifest next_seq_no isn't tested here — instead save ahead fails immediately:
    assert!(store
        .save(
            &id,
            SeqNo::new(5),
            EncodedSnapshot {
                manifest: ShardDurableSnapshot::MANIFEST.into(),
                schema_version: SchemaVersion::new(1),
                payload: vec![8; 8],
            },
        )
        .await
        .is_err());

    // TieredKvEngine corrupt pread fails closed (never returns Ok(None)).
    let ed = temp_dir("pread-corrupt");
    let mut eng = TieredKvEngine::open(
        TieredSstKvsConfig::new(&ed)
            .with_fsync(false)
            .with_kv_sep_threshold_bytes(128)
            .with_hot_memory_budget_bytes(Some(256)),
    )
    .unwrap();
    eng.put(b"k1".to_vec(), DataValue::Bytes(vec![b'Z'; 2048]), 1, None, 10);
    eng.flush(1).unwrap();
    assert!(eng.entry_is_cold(b"k1"));
    let b0 = ed.join(BLOB_DIR_NAME).join(blob_segment_file_name(0));
    let mut raw = fs::read(&b0).unwrap();
    let idx = raw.len() - 1;
    raw[idx] ^= 0xAA;
    fs::write(&b0, &raw).unwrap();
    assert!(eng.get(b"k1", 0).is_err());
    assert!(eng.scan(Bound::Unbounded, Bound::Unbounded, 10, 0).is_err());

    // Clean check on WAL store dir via hkvwal succeeds.
    let out = run_hkvwal(&["--engine", "actor", "verify", dir.to_str().unwrap()]);
    assert_eq!(out.status.code(), Some(0));

    let _ = fs::remove_dir_all(&dir);
    let _ = fs::remove_dir_all(&ed);
}
