#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use homekv::cluster::actor::ActorClusterMetricsSnapshot;
use homekv::cluster::sim::VoprBugMutation;
use homekv::data_model::{DataValue, EntryRecord, IdempotencyToken, ShardData, ValueType};
use homekv::data_plane::{
    compute_effective_scan_range, decode_request_v2, decode_response_v2, encode_request_v2,
    encode_response_v2, prefix_exclusive_upper_bound, scan_shard_data_at, CodecLimitsV2,
    RequestPayloadV2, RequestV2, ResponsePayloadV2, ResponseV2, ShardScanEntry, ShardScanPage,
    ShardScanQuery, Status, FRAME_PREFIX_LEN,
};
use homekv::data_plane_runtime::DataPlaneV2MetricsSnapshot;
use homekv::security::{AuthConfig, PrincipalRole};
use homekv::storage::{
    CompactBTreeSeqlockIndex, ConcurrentSkipListSeqlockIndex, OrderedShardIndex,
    OrderedValueEntry, OrderedWriteOp,
};

const EXPECTED_MACRO_SHA256: &str =
    "26b3765b6f0a542a669ef7381550a4165fc07149e7ec9e2d477894b6eb145179";

fn edn_bool(b: bool) -> &'static str {
    if b { "true" } else { "false" }
}

/// Pure-Rust SHA-1 (FIPS 180-4) for Git blob digests without `.git`.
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

/// Pure-Rust SHA-256 (FIPS 180-4) for verifying `.axl` macro parity.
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

fn macro_prefix_sha256(path: &Path) -> Option<String> {
    let bytes = fs::read(path).ok()?;
    let needle = b"(defrange-scan-index-harness ";
    let idx = bytes.windows(needle.len()).position(|w| w == needle)?;
    Some(sha256_hex(&bytes[..idx]))
}

fn has_non_comment_macro_call(src: &str, needle: &str) -> bool {
    src.lines().any(|line| {
        let trimmed = line.trim_start();
        if trimmed.starts_with("//") || trimmed.starts_with("///") || trimmed.starts_with("//!") {
            return false;
        }
        // Ignore unit test modules at the end of production files if present.
        trimmed.contains(needle)
    })
}

fn count_non_comment_println(path: &str) -> usize {
    let text = fs::read_to_string(path).unwrap_or_default();
    let code = text.split("\n#[cfg(test)]").next().unwrap_or(&text);
    code.lines()
        .filter(|line| {
            let trimmed = line.trim_start();
            !(trimmed.starts_with("//") || trimmed.starts_with("/*") || trimmed.starts_with('*'))
                && (trimmed.contains("println!(") || trimmed.contains("eprintln!("))
        })
        .count()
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
    let ordered_rs = fs::read_to_string("src/storage/ordered_index.rs").unwrap_or_default();
    let shard_actor = fs::read_to_string("src/cluster/actor/shard_actor.rs").unwrap_or_default();
    let coord = fs::read_to_string("src/cluster/actor/coordinator_actor.rs").unwrap_or_default();
    let persistence = fs::read_to_string("src/cluster/actor/persistence.rs").unwrap_or_default();
    let parking_lot_count = parking_lot_lock
        + ordered_rs.matches("parking_lot").count()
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
        (
            "specs/0001-homekv-v1/requirements.md",
            "22f8d4163e3e022e68b1dbb36c376d842e5f7ab8",
        ),
        (
            "specs/0005-three-node-openraft/requirements.md",
            "22839371d9f513a568609b70e82575c1a2a7211b",
        ),
        (
            "specs/0006-multi-raft-placement/requirements.md",
            "a96df8cd3a1859ed4a8143982dc3b8c3cdad2492",
        ),
        (
            "specs/0007-persistence-hardening/requirements.md",
            "89c83db0d74861bbd8ebbaf928b6c2a673297c56",
        ),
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

#[allow(clippy::too_many_arguments)]
fn format_row(
    surface: &str,
    sf: &SharedFacts,
    seqlock_atomic_batch_ok: bool,
    seqlock_epoch_pin_reentrancy_ok: bool,
    seqlock_poison_fail_closed_ok: bool,
    seqlock_drop_cleanup_ok: bool,
    scan_order_and_ttl_ok: bool,
    scan_prefix_ff_and_empty_ok: bool,
    scan_cursor_bounds_ok: bool,
    scan_kway_merge_ok: bool,
    actor_fast_view_lease_and_scope_ok: bool,
    actor_local_one_and_eventual_ok: bool,
    actor_quorum_primary_fallback_ok: bool,
    actor_held_range_lifecycle_ok: bool,
    raft_linearizable_barrier_ok: bool,
    wire_tags_and_prealloc_ok: bool,
    wire_frame_budget_ok: bool,
    security_shard_scan_readonly_ok: bool,
    http_grpc_resp_proto_ok: bool,
    btree_accounting_exact_ok: bool,
    skiplist_replace_retires_value_only_ok: bool,
    skiplist_reclaim_drains_zero_ok: bool,
    axl_macro_parity_ok: bool,
    bench_jsons_count: usize,
    docs_and_adr0004_ok: bool,
    stdio_hygiene_ok: bool,
) -> String {
    format!(
        "{{:surface \"{surface}\" \
          :seqlock-atomic-batch-ok {} \
          :seqlock-epoch-pin-reentrancy-ok {} \
          :seqlock-poison-fail-closed-ok {} \
          :seqlock-drop-cleanup-ok {} \
          :scan-order-and-ttl-ok {} \
          :scan-prefix-ff-and-empty-ok {} \
          :scan-cursor-bounds-ok {} \
          :scan-kway-merge-ok {} \
          :actor-fast-view-lease-and-scope-ok {} \
          :actor-local-one-and-eventual-ok {} \
          :actor-quorum-primary-fallback-ok {} \
          :actor-held-range-lifecycle-ok {} \
          :raft-linearizable-barrier-ok {} \
          :wire-tags-and-prealloc-ok {} \
          :wire-frame-budget-ok {} \
          :security-shard-scan-readonly-ok {} \
          :http-grpc-resp-proto-ok {} \
          :btree-accounting-exact-ok {} \
          :skiplist-replace-retires-value-only-ok {} \
          :skiplist-reclaim-drains-zero-ok {} \
          :axl-macro-parity-ok {} \
          :bench-jsons-count {} \
          :docs-and-adr0004-ok {} \
          :stdio-hygiene-ok {} \
          :cargo-version-100 {} \
          :lock-package-count {} \
          :parking-lot-count {} \
          :dp-series-count {} \
          :actor-series-count {} \
          :vopr-base-mutations-len {} \
          :formal-total {} \
          :protected-modules-present {} \
          :pinned-requirements-matched {}}}",
        edn_bool(seqlock_atomic_batch_ok),
        edn_bool(seqlock_epoch_pin_reentrancy_ok),
        edn_bool(seqlock_poison_fail_closed_ok),
        edn_bool(seqlock_drop_cleanup_ok),
        edn_bool(scan_order_and_ttl_ok),
        edn_bool(scan_prefix_ff_and_empty_ok),
        edn_bool(scan_cursor_bounds_ok),
        edn_bool(scan_kway_merge_ok),
        edn_bool(actor_fast_view_lease_and_scope_ok),
        edn_bool(actor_local_one_and_eventual_ok),
        edn_bool(actor_quorum_primary_fallback_ok),
        edn_bool(actor_held_range_lifecycle_ok),
        edn_bool(raft_linearizable_barrier_ok),
        edn_bool(wire_tags_and_prealloc_ok),
        edn_bool(wire_frame_budget_ok),
        edn_bool(security_shard_scan_readonly_ok),
        edn_bool(http_grpc_resp_proto_ok),
        edn_bool(btree_accounting_exact_ok),
        edn_bool(skiplist_replace_retires_value_only_ok),
        edn_bool(skiplist_reclaim_drains_zero_ok),
        edn_bool(axl_macro_parity_ok),
        bench_jsons_count,
        edn_bool(docs_and_adr0004_ok),
        edn_bool(stdio_hygiene_ok),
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

fn mk_entry(val: Vec<u8>, version: u64, expires_at_ms: Option<u64>) -> OrderedValueEntry {
    OrderedValueEntry {
        value_type: ValueType::Bytes,
        version,
        expires_at_ms,
        value: val,
    }
}

fn check_batch_atomicity<I: OrderedShardIndex + 'static>(idx: Arc<I>) -> bool {
    let batch_keys: Vec<Vec<u8>> = (0..6).map(|i| format!("at:{i}").into_bytes()).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let violations = Arc::new(AtomicUsize::new(0));
    let mut readers = Vec::new();
    for _ in 0..3 {
        let id = Arc::clone(&idx);
        let st = Arc::clone(&stop);
        let vio = Arc::clone(&violations);
        readers.push(thread::spawn(move || {
            while !st.load(Ordering::Relaxed) {
                let (items, _) = id.scan_range(b"at:", Some(b"at;"), 0, 12, true);
                if !items.is_empty() {
                    if items.len() != 6 {
                        vio.fetch_add(1, Ordering::Relaxed);
                    } else {
                        let v0 = items[0].version;
                        if items.iter().any(|it| it.version != v0) {
                            vio.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }
        }));
    }
    for round in 1..=100u64 {
        let ops: Vec<OrderedWriteOp> = batch_keys
            .iter()
            .map(|k| OrderedWriteOp::Put {
                key: k.clone(),
                entry: mk_entry(vec![(round & 0xFF) as u8; 16], round, None),
            })
            .collect();
        idx.apply_batch(&ops);
    }
    stop.store(true, Ordering::Release);
    for r in readers {
        if r.join().is_err() {
            return false;
        }
    }
    violations.load(Ordering::Relaxed) == 0
}

fn probe_seqlock(sf: &SharedFacts) -> String {
    let seqlock_atomic_batch_ok = check_batch_atomicity(Arc::new(CompactBTreeSeqlockIndex::new()))
        && check_batch_atomicity(Arc::new(ConcurrentSkipListSeqlockIndex::new()));

    let ordered_rs = fs::read_to_string("src/storage/ordered_index.rs").unwrap_or_default();
    let seqlock_epoch_pin_reentrancy_ok = ordered_rs.contains("THREAD_READER_SLOTS")
        && ordered_rs.contains("handle.depth += 1")
        && ordered_rs.contains("if handle.depth == 0")
        && ordered_rs.contains("global_epoch: AtomicU64::new(1)")
        && ordered_rs.contains("fence(Ordering::SeqCst)")
        && ordered_rs.contains("writer.retired.reserve(");

    let seqlock_poison_fail_closed_ok = ordered_rs.contains("poisoned: AtomicBool")
        && ordered_rs.contains("self.version.poisoned.store(true, Ordering::Release)")
        && ordered_rs.contains("assert_not_poisoned");

    let seqlock_drop_cleanup_ok = {
        let sl = ConcurrentSkipListSeqlockIndex::new();
        for i in 0..32u8 {
            sl.put(vec![i], mk_entry(vec![i; 24], 1, None));
        }
        for i in 0..16u8 {
            let _ = sl.delete(&[i]);
        }
        let reclaimed_ok = sl.try_reclaim() >= 16 && sl.retired_bytes() == 0;
        drop(sl);
        reclaimed_ok
            && ordered_rs.contains("let mut curr = self.head.next[0].load(Ordering::Relaxed);")
            && ordered_rs.contains("unsafe impl Send for RetiredItem {}")
    };

    format_row(
        "seqlock",
        sf,
        seqlock_atomic_batch_ok,
        seqlock_epoch_pin_reentrancy_ok,
        seqlock_poison_fail_closed_ok,
        seqlock_drop_cleanup_ok,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        0,
        false,
        false,
    )
}

fn probe_scan_order_ttl(sf: &SharedFacts) -> String {
    let limits = CodecLimitsV2::default();
    let mut data = ShardData::default();
    data.entries.insert(
        vec![0x00, 0x01],
        EntryRecord {
            value: DataValue::Bytes(b"zero".to_vec()),
            version: 1,
            expires_at_ms: None,
        },
    );
    data.entries.insert(
        b"exp".to_vec(),
        EntryRecord {
            value: DataValue::Bytes(b"gone".to_vec()),
            version: 2,
            expires_at_ms: Some(100),
        },
    );
    data.entries.insert(
        vec![0xFF, 0xFE],
        EntryRecord {
            value: DataValue::Bytes(b"hi1".to_vec()),
            version: 3,
            expires_at_ms: None,
        },
    );
    data.entries.insert(
        vec![0xFF, 0xFF],
        EntryRecord {
            value: DataValue::Bytes(b"hi2".to_vec()),
            version: 4,
            expires_at_ms: None,
        },
    );

    let q_p1 = ShardScanQuery {
        start_key: Vec::new(),
        end_key: None,
        prefix: None,
        limit: 2,
        include_values: true,
    };
    let p1 = scan_shard_data_at(&data, 100, &q_p1, limits).ok();
    let scan_order_and_ttl_ok = match &p1 {
        Some(page) => {
            page.entries.len() == 2
                && page.entries[0].key == vec![0x00, 0x01]
                && page.entries[1].key == vec![0xFF, 0xFE]
                && page.next_start_key.as_deref() == Some(&[0xFF, 0xFF][..])
        }
        None => false,
    };

    let scan_prefix_ff_and_empty_ok = prefix_exclusive_upper_bound(&[0xFF, 0xFF]).is_none()
        && prefix_exclusive_upper_bound(&[0x01, 0xFF]).as_deref() == Some(&[0x02][..])
        && matches!(
            compute_effective_scan_range(b"z", Some(b"a"), None),
            None
        )
        && matches!(
            compute_effective_scan_range(b"b", Some(b"b"), None),
            None
        )
        && scan_shard_data_at(
            &data,
            100,
            &ShardScanQuery {
                start_key: Vec::new(),
                end_key: None,
                prefix: Some(vec![0xFF, 0xFF]),
                limit: 10,
                include_values: false,
            },
            limits,
        )
        .map_or(false, |p| {
            p.entries.len() == 1
                && p.entries[0].key == vec![0xFF, 0xFF]
                && p.entries[0].value.is_none()
                && p.next_start_key.is_none()
        });

    let q_p2 = ShardScanQuery {
        start_key: vec![0xFF, 0xFF],
        end_key: None,
        prefix: None,
        limit: 2,
        include_values: true,
    };
    let p2_ok = scan_shard_data_at(&data, 100, &q_p2, limits).map_or(false, |p| {
        p.entries.len() == 1
            && p.entries[0].key == vec![0xFF, 0xFF]
            && p.next_start_key.is_none()
    });
    let bad_next_frame = encode_response_v2(
        &ResponseV2 {
            request_id: 7,
            status: Status::Ok,
            payload: ResponsePayloadV2::ShardScan(ShardScanPage {
                entries: vec![ShardScanEntry {
                    key: b"b".to_vec(),
                    value_type: ValueType::Bytes,
                    version: 1,
                    value: None,
                }],
                next_start_key: Some(b"b".to_vec()),
            }),
        },
        limits,
    );
    let scan_cursor_bounds_ok = p2_ok && bad_next_frame.is_err();

    let client_rs = fs::read_to_string("src/client.rs").unwrap_or_default();
    let scan_kway_merge_ok = client_rs.contains("pub async fn scan_shard")
        && client_rs.contains("pub async fn scan(")
        && client_rs.contains("BinaryHeap")
        && client_rs.contains("earliest_cursor");

    format_row(
        "scan-order-ttl",
        sf,
        false,
        false,
        false,
        false,
        scan_order_and_ttl_ok,
        scan_prefix_ff_and_empty_ok,
        scan_cursor_bounds_ok,
        scan_kway_merge_ok,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        0,
        false,
        false,
    )
}

fn probe_actor_raft_modes(sf: &SharedFacts) -> String {
    let shard_actor = fs::read_to_string("src/cluster/actor/shard_actor.rs").unwrap_or_default();
    let node_rs = fs::read_to_string("src/cluster/actor/node.rs").unwrap_or_default();
    let coord_rs = fs::read_to_string("src/cluster/actor/coordinator_actor.rs").unwrap_or_default();
    let raft_dp = fs::read_to_string("src/raft_data_plane.rs").unwrap_or_default();
    let adapter_rs = fs::read_to_string("src/data_plane_adapter.rs").unwrap_or_default();

    let actor_fast_view_lease_and_scope_ok = shard_actor.contains("pub fn try_scan(")
        && shard_actor.contains("self.inflight_persist_ops.load(Ordering::Acquire) != 0")
        && shard_actor.contains("self.dirty_count.load(Ordering::Acquire) != 0")
        && node_rs.contains("ReadLeaseScope::AllReplicas")
        && node_rs.contains("primary_same_region")
        && node_rs.contains("local_lease_reads_total");

    let actor_local_one_and_eventual_ok = shard_actor.contains("pub fn try_scan_local_one(")
        && shard_actor.contains("self.has_snapshot.load(Ordering::Acquire)")
        && coord_rs.contains("pub fn scan_range(")
        && node_rs.contains("eventual_shards[shard_id as usize].scan_range(");

    let actor_quorum_primary_fallback_ok =
        node_rs.contains("ReadConsistency::Quorum { .. } | ReadConsistency::LocalQuorum { .. }")
            && shard_actor.contains("Strictly do NOT increment local_lease_reads_total");

    let actor_held_range_lifecycle_ok = shard_actor.contains("held_range_scans")
        && shard_actor.contains("HandlePrimaryShardScan")
        && shard_actor.contains("PendingPrimaryAction::PrimaryShardScan")
        && node_rs.contains("ClusterWireMessage::PrimaryShardScanAndLease");

    let raft_linearizable_barrier_ok = raft_dp.contains("self.raft.ensure_linearizable().await")
        && raft_dp.contains("self.state_machine.view_v2().await")
        && raft_dp.contains("scan_shard_data_at(&view.data")
        && adapter_rs.contains("RequestPayloadV2::ShardScan");

    format_row(
        "actor-raft-modes",
        sf,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        actor_fast_view_lease_and_scope_ok,
        actor_local_one_and_eventual_ok,
        actor_quorum_primary_fallback_ok,
        actor_held_range_lifecycle_ok,
        raft_linearizable_barrier_ok,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        0,
        false,
        false,
    )
}

fn probe_wire_rbac(sf: &SharedFacts) -> String {
    let limits = CodecLimitsV2::default();
    let valid_query = ShardScanQuery {
        start_key: vec![0x00],
        end_key: Some(vec![0xFF]),
        prefix: None,
        limit: 16,
        include_values: true,
    };
    let req_frame = encode_request_v2(
        &RequestV2 {
            request_id: 1,
            shard_id: 5,
            token: None,
            payload: RequestPayloadV2::ShardScan(valid_query.clone()),
        },
        limits,
    );
    let resp_frame = encode_response_v2(
        &ResponseV2 {
            request_id: 1,
            status: Status::Ok,
            payload: ResponsePayloadV2::ShardScan(ShardScanPage {
                entries: vec![ShardScanEntry {
                    key: vec![0x01],
                    value_type: ValueType::Bytes,
                    version: 9,
                    value: Some(b"ok".to_vec()),
                }],
                next_start_key: Some(vec![0x02]),
            }),
        },
        limits,
    );

    // Request layout: FRAME_PREFIX_LEN(12) + req_id(8) + shard_id(2) + req_flags(2) = 24 before payload tag.
    let req_tag_off = FRAME_PREFIX_LEN + 12;
    let req_tag_ok = req_frame
        .as_ref()
        .map_or(false, |f| f.len() > req_tag_off && f[req_tag_off] == 3);
    // Response layout: FRAME_PREFIX_LEN(12) + req_id(8) + status(2) + resp_flags(2) = 24 before payload tag.
    let resp_tag_off = FRAME_PREFIX_LEN + 12;
    let resp_tag_ok = resp_frame
        .as_ref()
        .map_or(false, |f| f.len() > resp_tag_off && f[resp_tag_off] == 5);
    let roundtrip_ok = req_frame
        .and_then(|f| decode_request_v2(&f, limits))
        .map_or(false, |r| {
            matches!(r.payload, RequestPayloadV2::ShardScan(q) if q == valid_query)
        })
        && resp_frame
            .and_then(|f| decode_response_v2(&f, limits))
            .map_or(false, |r| {
                r.status == Status::Ok && matches!(r.payload, ResponsePayloadV2::ShardScan(_))
            });

    let tok_rej = encode_request_v2(
        &RequestV2 {
            request_id: 2,
            shard_id: 0,
            token: Some(IdempotencyToken {
                client_id: 1,
                seq_no: 1,
            }),
            payload: RequestPayloadV2::ShardScan(valid_query.clone()),
        },
        limits,
    )
    .is_err();
    let zero_lim_rej = encode_request_v2(
        &RequestV2 {
            request_id: 3,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::ShardScan(ShardScanQuery {
                limit: 0,
                ..valid_query.clone()
            }),
        },
        limits,
    )
    .is_err();
    let bad_shard_rej = encode_request_v2(
        &RequestV2 {
            request_id: 4,
            shard_id: 1024,
            token: None,
            payload: RequestPayloadV2::ShardScan(valid_query.clone()),
        },
        limits,
    )
    .is_err();
    let bad_pair_rej = encode_response_v2(
        &ResponseV2 {
            request_id: 5,
            status: Status::NotFound,
            payload: ResponsePayloadV2::ShardScan(ShardScanPage {
                entries: Vec::new(),
                next_start_key: None,
            }),
        },
        limits,
    )
    .is_err();
    let wire_tags_and_prealloc_ok =
        req_tag_ok && resp_tag_ok && roundtrip_ok && tok_rej && zero_lim_rej && bad_shard_rej && bad_pair_rej;

    // Frame budget truncation (`max_frame - 256`).
    let mut big_data = ShardData::default();
    for i in 0..8u8 {
        big_data.entries.insert(
            vec![b'k', i],
            EntryRecord {
                value: DataValue::Bytes(vec![b'x'; 200]),
                version: i as u64 + 1,
                expires_at_ms: None,
            },
        );
    }
    let tight_limits = CodecLimitsV2 {
        base: homekv::data_plane::CodecLimits {
            max_frame: 700,
            ..Default::default()
        },
        ..Default::default()
    };
    let wire_frame_budget_ok = scan_shard_data_at(
        &big_data,
        0,
        &ShardScanQuery {
            start_key: Vec::new(),
            end_key: None,
            prefix: None,
            limit: 8,
            include_values: true,
        },
        tight_limits,
    )
    .map_or(false, |p| !p.entries.is_empty() && p.entries.len() < 8 && p.next_start_key.is_some());

    let security_shard_scan_readonly_ok =
        AuthConfig::role_for_v2_payload(&RequestPayloadV2::ShardScan(valid_query))
            == PrincipalRole::ReadOnly;

    let proto = fs::read_to_string("api/proto/homekv_service.proto").unwrap_or_default();
    let homekv_rs = fs::read_to_string("src/bin/homekv.rs").unwrap_or_default();
    let resp_rs = fs::read_to_string("src/resp_gateway.rs").unwrap_or_default();
    let http_grpc_resp_proto_ok = proto.contains("package homekv.v1;")
        && !proto.contains("rpc Put(")
        && proto.contains("rpc Scan(ScanRequest) returns (ScanResponse);")
        && homekv_rs.contains("\"/v1/kv/scan\" => Some((HttpRoute::KvScan, \"\"))")
        && homekv_rs.contains("Allow: GET, POST\\r\\n")
        && homekv_rs.contains("conflicting start and cursor parameters")
        && resp_rs.contains("b\"SCAN\"")
        && resp_rs.contains("b\"HKV.SCAN\"");

    format_row(
        "wire-rbac",
        sf,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        wire_tags_and_prealloc_ok,
        wire_frame_budget_ok,
        security_shard_scan_readonly_ok,
        http_grpc_resp_proto_ok,
        false,
        false,
        false,
        false,
        0,
        false,
        false,
    )
}

fn probe_memory_accounting(sf: &SharedFacts) -> String {
    let k = vec![b'k'; 32];
    let v1 = vec![1u8; 96];
    let v2 = vec![2u8; 224];
    let v3 = vec![3u8; 64];

    let bt = CompactBTreeSeqlockIndex::new();
    bt.put(k.clone(), mk_entry(v1.clone(), 1, None));
    let bt1 = (bt.live_logical_bytes(), bt.retired_bytes()) == (128, 0);
    bt.put(k.clone(), mk_entry(v2.clone(), 2, None));
    let bt2 = (bt.live_logical_bytes(), bt.retired_bytes()) == (256, 0);
    bt.put(k.clone(), mk_entry(v3.clone(), 3, None));
    let bt3 = (bt.live_logical_bytes(), bt.retired_bytes()) == (96, 0);
    let bt4 = bt.delete(&k) && (bt.live_logical_bytes(), bt.retired_bytes()) == (0, 0);
    let btree_accounting_exact_ok = bt1 && bt2 && bt3 && bt4;

    let sl = ConcurrentSkipListSeqlockIndex::new();
    sl.put(k.clone(), mk_entry(v1, 1, None));
    let s1 = (sl.live_logical_bytes(), sl.retired_bytes()) == (128, 0);
    sl.put(k.clone(), mk_entry(v2, 2, None));
    // Value-only replace MUST retire old value (96), NOT key.len() (32).
    let s2 = (sl.live_logical_bytes(), sl.retired_bytes()) == (256, 96);
    sl.put(k.clone(), mk_entry(v3, 3, None));
    let s3 = (sl.live_logical_bytes(), sl.retired_bytes()) == (96, 320);
    let skiplist_replace_retires_value_only_ok = s1 && s2 && s3;

    sl.try_reclaim();
    let r1 = (sl.live_logical_bytes(), sl.retired_bytes()) == (96, 0);
    let r2 = sl.delete(&k) && (sl.live_logical_bytes(), sl.retired_bytes()) == (0, 96);
    sl.try_reclaim();
    let r3 = (sl.live_logical_bytes(), sl.retired_bytes()) == (0, 0);
    let skiplist_reclaim_drains_zero_ok = r1 && r2 && r3;

    format_row(
        "memory-accounting",
        sf,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        btree_accounting_exact_ok,
        skiplist_replace_retires_value_only_ok,
        skiplist_reclaim_drains_zero_ok,
        false,
        0,
        false,
        false,
    )
}

fn probe_repo_compat(sf: &SharedFacts) -> String {
    let axl_paths = [
        Path::new("symbolics/axl/range_scan_index_defer.axl"),
        Path::new("symbolics/axl/range_scan_index_deny.axl"),
        Path::new("symbolics/axl/range_scan_index_allow.axl"),
    ];
    let axl_macro_parity_ok = if axl_paths.iter().any(|p| p.exists()) {
        match (
            macro_prefix_sha256(axl_paths[0]),
            macro_prefix_sha256(axl_paths[1]),
            macro_prefix_sha256(axl_paths[2]),
        ) {
            (Some(a), Some(b), Some(c)) => a == EXPECTED_MACRO_SHA256 && a == b && b == c,
            _ => false,
        }
    } else {
        [
            "symbolics/models/dsl/range_scan_index.lisp",
            "symbolics/models/range_scan_index.edn",
            "symbolics/dsl/axiom_migration_defer.edn",
            "symbolics/dsl/axiom_migration_deny.edn",
            "symbolics/dsl/axiom_migration_allow.edn",
        ]
        .iter()
        .all(|p| fs::metadata(p).is_ok_and(|m| m.is_file() && m.len() > 0))
            && fs::read_to_string("symbolics/models/range_scan_index.edn")
                .is_ok_and(|s| s.contains(":id \"homekv/range-scan-index-contracts\""))
    };

    let bench_jsons_count = fs::read_dir("benchmarks/results")
        .map(|rd| {
            rd.flatten()
                .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("json"))
                .count()
        })
        .unwrap_or(0);

    let roadmap = fs::read_to_string("docs/roadmap.md").unwrap_or_default();
    let adr4 = fs::read_to_string("docs/adr/0004-crossbeam-storage-concurrency.md").unwrap_or_default();
    let docs_and_adr0004_ok = roadmap.matches("— `Verified`").count() == 6
        && adr4.contains("- Status: Accepted")
        && adr4.contains("compact_btree_seqlock")
        && adr4.contains("concurrent_skiplist_seqlock")
        && adr4.contains("fxhashmap_rwlock_baseline")
        && Path::new("specs/0019-range-scan-and-ordered-index/requirements.md").exists()
        && Path::new("specs/0019-range-scan-and-ordered-index/design.md").exists()
        && Path::new("specs/0019-range-scan-and-ordered-index/tasks.md").exists()
        && Path::new("specs/0019-range-scan-and-ordered-index/verification.md").exists();

    let stdio_hygiene_ok = count_non_comment_println("src/bin/homekv.rs") == 0
        && count_non_comment_println("src/resp_gateway.rs") == 0
        && !has_non_comment_macro_call(
            &fs::read_to_string("src/storage/ordered_index.rs").unwrap_or_default(),
            "todo!(",
        );

    let _ = AtomicU64::new(0);

    format_row(
        "repo-compat",
        sf,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        false,
        axl_macro_parity_ok,
        bench_jsons_count,
        docs_and_adr0004_ok,
        stdio_hygiene_ok,
    )
}

#[test]
fn nomos_range_scan_index_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let sf = inspect_shared_facts();
    let rows = vec![
        probe_seqlock(&sf),
        probe_scan_order_ttl(&sf),
        probe_actor_raft_modes(&sf),
        probe_wire_rbac(&sf),
        probe_memory_accounting(&sf),
        probe_repo_compat(&sf),
    ];
    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("range_scan_index.edn"), body)
        .expect("write range_scan_index.edn");
}
