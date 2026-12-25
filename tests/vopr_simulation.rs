//! Integration tests for deterministic VOPR failure simulation across both
//! `cluster-actor` and `cluster-raft` backends (compiling cleanly in
//! `single-node` builds as well).

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
use std::collections::BTreeSet;
#[cfg(feature = "cluster-actor")]
use std::time::{Duration, Instant};

#[cfg(feature = "cluster-actor")]
use homekv::cluster::actor::consensus::{
    ceil_duration_ms, compute_grantee_valid_until, compute_grantor_guard_until,
    compute_sublease_grant_ms, DEFAULT_CLOCK_DRIFT_GUARD, DEFAULT_LEASE_DURATION,
};
#[cfg(feature = "cluster-actor")]
use homekv::cluster::actor::persistence::ShardWalEvent;
#[cfg(feature = "cluster-actor")]
use homekv::cluster::actor::sim::{
    ceil_ns_to_ms, local_grantee_valid_until_ns, local_grantor_guard_until_ns,
    local_sublease_grant_ms, run_campaign, run_presend_fsync_regression, run_simulation,
    validate_lease_skew_sample, verify_all_mutations, LeaseSkewSample, SimClockCluster,
    SimDiskCluster, VoprBugMutation, DEFAULT_DRIFT_MS, DEFAULT_LEASE_MS, MAX_RATE_PPM,
    MIN_RATE_PPM,
};
#[cfg(feature = "cluster-actor")]
use homekv::cluster::actor::Ballot;

#[cfg(feature = "cluster-raft")]
use homekv::cluster::sim::{
    run_all_raft_storage_fault_checks, run_raft_campaign, run_raft_simulation,
    verify_all_raft_mutations, RaftBugMutation, SimRaftDiskCluster,
};

#[cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]
use homekv::cluster::sim::dispatch_simulation;
#[cfg(feature = "cluster-actor")]
use homekv::cluster::sim::emit_axiom_jsonl_facts;
#[cfg(feature = "cluster-raft")]
use homekv::cluster::sim::VoprBackendMode;
#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
use homekv::cluster::sim::{
    check_key_linearizable, LinkPolicy, SimClientOp, SimCommandKind, SimConfig, SimNetwork,
    SimPrng, StorageFaultClass, VoprProfile, VoprTopology,
};
#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
use homekv::data_model::{DataResponse, MutationResult};

#[cfg(feature = "cluster-actor")]
#[test]
fn prng_and_clock_skew_match_consensus_helpers_and_worst_case_bounds() {
    let mut a = SimPrng::from_seed(42);
    let mut b = SimPrng::from_seed(42);
    for _ in 0..64 {
        assert_eq!(a.next_u64(), b.next_u64());
    }

    // Cross-check integer ns helpers against consensus.rs Instant helpers.
    let base = Instant::now();
    let local_ns = 50_000_000_000_u64;
    let now_inst = base + Duration::from_nanos(local_ns);
    assert_eq!(
        local_grantor_guard_until_ns(local_ns, DEFAULT_LEASE_MS, DEFAULT_DRIFT_MS),
        local_ns
            + compute_grantor_guard_until(
                now_inst,
                DEFAULT_LEASE_DURATION,
                DEFAULT_CLOCK_DRIFT_GUARD
            )
            .duration_since(now_inst)
            .as_nanos() as u64
    );
    assert_eq!(
        local_grantee_valid_until_ns(local_ns, 100),
        local_ns
            + compute_grantee_valid_until(now_inst, 100)
                .duration_since(now_inst)
                .as_nanos() as u64
    );
    for elapsed_ms in [0u64, 1, 50, 89, 90, 91, 119, 120] {
        let p_until_ns = local_ns + DEFAULT_LEASE_MS * 1_000_000;
        let check_ns = local_ns + elapsed_ms * 1_000_000;
        let p_until = base + Duration::from_nanos(p_until_ns);
        let check = base + Duration::from_nanos(check_ns);
        assert_eq!(
            local_sublease_grant_ms(check_ns, p_until_ns, DEFAULT_DRIFT_MS),
            compute_sublease_grant_ms(check, p_until, DEFAULT_CLOCK_DRIFT_GUARD)
        );
    }
    assert_eq!(
        ceil_ns_to_ms(135_000_001),
        ceil_duration_ms(Duration::from_nanos(135_000_001))
    );

    // Verify opposing worst-case 0.95x vs 1.05x skew chain & S2 t_b_send < t_p_send.
    let valid_worst = LeaseSkewSample {
        id: "worst-sub".into(),
        capture_mode: "single-instant".into(),
        t_send_capture: "before-wire-send".into(),
        t_p_send_us: 600,
        t_b_send_us: 500, // S2: intentionally before t_p_send
        t_p_grant_us: 1_500,
        t_p_reply_send_us: 2_000,
        t_b_recv_us: 2_500,
        t_a_recv_us: 600,
        primary_rem_ms: 118,
        granted_sublease_ms: 100,
        roster_guard_ms: 115,
        majority_guard_ms: 135,
        voter_node_id: 2,
        r_b_ppm: MIN_RATE_PPM,
        r_p_ppm: MAX_RATE_PPM,
        r_a_ppm: MAX_RATE_PPM,
    };
    validate_lease_skew_sample(&valid_worst, DEFAULT_LEASE_MS, DEFAULT_DRIFT_MS)
        .expect("worst-case valid sample must pass");

    // Verify S4 violation (t_p_send > t_a_recv) is rejected.
    let mut bad_s4 = valid_worst.clone();
    bad_s4.t_a_recv_us = 599;
    assert!(validate_lease_skew_sample(&bad_s4, DEFAULT_LEASE_MS, DEFAULT_DRIFT_MS).is_err());

    // Verify clock conversions round conservatively without overflow.
    let clk = SimClockCluster::from_explicit(&[
        (1, MIN_RATE_PPM, 10_000_000_000),
        (2, MAX_RATE_PPM, 20_000_000_000),
    ]);
    let slow = clk.node(1);
    let fast = clk.node(2);
    assert!(
        slow.local_dur_to_global_ceil_ns(120_000_000)
            < fast.local_dur_to_global_floor_ns(135_000_000)
    );
    assert!(
        fast.local_dur_to_global_ceil_ns(135_000_000)
            >= slow.local_dur_to_global_ceil_ns(120_000_000)
    );
}

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
#[test]
fn asymmetric_gray_partition_isolates_one_way_and_heals_cleanly() {
    let mut prng = SimPrng::from_seed(99);
    let nodes = [1u64, 2, 3];
    let mut net = SimNetwork::new(&nodes, LinkPolicy::healthy(1_000_000, 1_000_000));

    net.partition_one_way(2, 1); // 2 -> 1 dropped, 1 -> 2 still flows!
    assert!(net.is_partitioned(2, 1));
    assert!(!net.is_partitioned(1, 2));
    assert!(net.send(0, 1, 2, "ping", &mut prng).is_some());
    assert!(net.send(0, 2, 1, "pong", &mut prng).is_none());
    assert_eq!(net.stats().asymmetric_partitions_injected, 1);
    assert_eq!(net.stats().packets_dropped, 1);

    let mut core = BTreeSet::new();
    core.insert(1);
    core.insert(2);
    net.heal_between(&core);
    assert!(net
        .send(1_000_000, 2, 1, "pong-healed", &mut prng)
        .is_some());
    // Unhealed node 3 stays reachable only per default; isolate_outside isolates it.
    net.isolate_outside(&core);
    assert!(net.is_partitioned(1, 3));
    assert!(net.is_partitioned(3, 1));
    assert!(!net.is_partitioned(1, 2));
    assert!(!net.is_partitioned(2, 1));
}

#[cfg(feature = "cluster-actor")]
#[test]
fn storage_injector_exercises_all_9_fault_classes_on_real_actor_wal_store() {
    use homekv::cluster::actor::shard_actor::ShardDurableState;

    for (idx, class) in StorageFaultClass::ALL.iter().copied().enumerate() {
        let mut prng = SimPrng::from_seed(700 + idx as u64);
        let mut disk = SimDiskCluster::new(700 + idx as u64, 3, &[1, 2, 3], 0, false)
            .expect("open disk cluster");

        // Append enough events to roll segments (256B) and trigger snapshot (every 4 events) + compaction.
        let mut st = ShardDurableState::new();
        for seq in 1..=10u64 {
            let ev = ShardWalEvent::FencePromised {
                epoch: 1,
                fence: Ballot {
                    round: seq,
                    node_id: 1,
                },
                as_of_ts_ms: 1_000 + seq,
            };
            st = disk
                .apply_and_persist_event(1, &st, ev)
                .expect("persist event");
        }
        assert!(
            disk.wal_segment_count(1) >= 2,
            "expected rolled WAL segments for {class:?}"
        );
        assert!(
            disk.has_snapshot_file(1),
            "expected snapshot.dat for {class:?}"
        );
        assert!(disk.has_meta_file(1), "expected meta.bin for {class:?}");
        assert!(disk.has_id_file(1), "expected id.bin for {class:?}");

        match class {
            StorageFaultClass::TransientIoError => {
                let before_digest = st.state_digest();
                disk.arm_transient_io_error(1);
                let bad_ev = ShardWalEvent::FencePromised {
                    epoch: 1,
                    fence: Ballot {
                        round: 99,
                        node_id: 1,
                    },
                    as_of_ts_ms: 2_000,
                };
                assert!(disk.apply_and_persist_event(1, &st, bad_ev).is_err());
                disk.crash_and_close(1);
                let (rec, _, _, lost_acked) = disk
                    .reopen_and_recover(1, None, false)
                    .expect("recover cleanly after transient IO error");
                assert_eq!(lost_acked, 0);
                assert_eq!(rec.state_digest(), before_digest);
                assert_eq!(disk.stats().transient_io_errors, 1);
            }
            StorageFaultClass::ActiveWalTornTail => {
                let before_digest = st.state_digest();
                disk.crash_and_close(1);
                assert!(disk.inject_active_torn_tail(1, &mut prng).unwrap());
                let (rec, wal_stats, bypassed, lost_acked) = disk
                    .reopen_and_recover(1, Some(class), false)
                    .expect("torn tail must recover");
                assert!(!bypassed);
                assert_eq!(lost_acked, 0);
                assert!(wal_stats.torn_tails_truncated >= 1);
                assert_eq!(rec.state_digest(), before_digest);
            }
            perm => {
                disk.crash_and_close(1);
                assert!(
                    disk.inject_permanent_corruption(1, perm, false).unwrap(),
                    "failed to inject {perm:?}"
                );
                let res = disk.reopen_and_recover(1, Some(perm), false);
                assert!(res.is_err(), "{perm:?} must fail closed");
                assert!(disk.is_quarantined(1), "{perm:?} must quarantine node");
                assert_eq!(disk.corrupt_nodes().len(), 1);
                // Minority cap for RF=3 is 1, so second permanent corruption must be refused.
                disk.crash_and_close(2);
                assert!(!disk.inject_permanent_corruption(2, perm, false).unwrap());
            }
        }
    }
}

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
#[test]
fn wgl_oracle_accepts_valid_concurrent_history_and_rejects_stale_read() {
    let key = b"k".to_vec();
    let write_ok = SimClientOp {
        op_id: 1,
        client_id: 1,
        key: key.clone(),
        command: SimCommandKind::SetAlways {
            value: b"v1".to_vec(),
        },
        token: None,
        invoke_ns: 100,
        complete_ns: Some(200),
        effective_ts_ms: 1_000,
        result: Some(Ok(DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        }))),
        served_by_backup: false,
        is_retry: false,
        post_heal: false,
    };
    let read_fresh = SimClientOp {
        op_id: 2,
        client_id: 2,
        key: key.clone(),
        command: SimCommandKind::Get,
        token: None,
        invoke_ns: 210,
        complete_ns: Some(250),
        effective_ts_ms: 1_001,
        result: Some(Ok(DataResponse::OptBytes(Some(b"v1".to_vec())))),
        served_by_backup: true,
        is_retry: false,
        post_heal: false,
    };
    assert!(check_key_linearizable(&key, &[&write_ok, &read_fresh]).is_ok());

    let mut read_stale = read_fresh.clone();
    read_stale.result = Some(Ok(DataResponse::OptBytes(None)));
    assert!(check_key_linearizable(&key, &[&write_ok, &read_stale]).is_err());
}

#[cfg(feature = "cluster-actor")]
#[test]
fn replay_determinism_holds_across_all_3_profiles_and_2_topologies() {
    for (p_idx, &profile) in VoprProfile::ALL.iter().enumerate() {
        for (t_idx, &topology) in VoprTopology::ALL.iter().enumerate() {
            let seed = 100 + (p_idx as u64) * 10 + (t_idx as u64);
            let r1 = run_simulation(SimConfig::new(seed, profile, topology)).expect("run 1");
            let r2 = run_simulation(SimConfig::new(seed, profile, topology)).expect("run 2");
            assert!(
                r1.passed(),
                "run 1 failed for {profile:?}/{topology:?}: {:?}",
                r1.violations
            );
            assert!(r1.replay_digest.starts_with("xxh3:"));
            assert_eq!(
                r1.replay_digest, r2.replay_digest,
                "digest mismatch for {profile:?}/{topology:?}"
            );
            assert_eq!(
                r1.ticks, r2.ticks,
                "tick mismatch for {profile:?}/{topology:?}"
            );
            assert!(r1.ticks > 0);
        }
    }
}

#[cfg(feature = "cluster-actor")]
#[test]
fn campaign_144_seeds_passes_with_non_vacuous_faults_and_25k_states() {
    let reports = run_campaign(24, 1_000, false).expect("144-seed campaign");
    assert_eq!(reports.len(), 144);

    let mut total_states = 0u64;
    let mut rd_drops = 0u64;
    let mut rd_asym = 0u64;
    let mut rd_torn = 0u64;
    let mut rd_corrupt = 0u64;
    let mut rd_reboots = 0u64;
    let mut ra_drops = 0u64;
    let mut ra_asym = 0u64;
    let mut ra_torn = 0u64;
    let mut ra_corrupt = 0u64;
    let mut ra_reboots = 0u64;

    for r in &reports {
        assert!(
            r.passed(),
            "seed={} profile={} topo={} failed: violations={:?} liveness={:?}",
            r.seed,
            r.profile,
            r.topology,
            r.violations,
            r.liveness
        );
        assert_eq!(r.corrupt_votes_cast, 0);
        assert_eq!(r.lost_acked_writes, 0);
        assert_eq!(r.liveness.core_divergent_replicas, 0);
        assert!(r.liveness.post_heal_writes >= 1);
        assert!(r.liveness.post_heal_0rtt_reads >= 1);
        assert!(r.liveness.heal_elapsed_ms <= 1_000);
        total_states += r.states_explored;

        if r.profile == "red-desert" {
            rd_drops += r.packets_dropped;
            rd_asym += r.asymmetric_partitions;
            rd_torn += r.torn_tails_truncated;
            rd_corrupt += r.permanent_corruptions;
            rd_reboots += r.reboots;
        } else if r.profile == "radioactive" {
            ra_drops += r.packets_dropped;
            ra_asym += r.asymmetric_partitions;
            ra_torn += r.torn_tails_truncated;
            ra_corrupt += r.permanent_corruptions;
            ra_reboots += r.reboots;
        }
    }

    assert!(
        total_states >= 25_000,
        "expected >= 25_000 unique states explored, got {total_states}"
    );
    assert!(rd_drops > 0 && rd_asym > 0 && rd_torn > 0 && rd_corrupt > 0 && rd_reboots > 0);
    assert!(ra_drops > 0 && ra_asym > 0 && ra_torn > 0 && ra_corrupt > 0 && ra_reboots > 0);

    // Ensure JSONL emission succeeds cleanly for Axiom ingest format.
    let tmp_facts =
        std::env::temp_dir().join(format!("hkvsim-facts-test-{}.jsonl", std::process::id()));
    let lines = emit_axiom_jsonl_facts(&reports[..6], &[], &tmp_facts).expect("emit jsonl facts");
    assert!(lines >= 12);
    let _ = std::fs::remove_file(&tmp_facts);
}

#[cfg(feature = "cluster-actor")]
#[test]
fn presend_fsync_delay_s4_regression_renews_and_serves_0rtt_backup_reads() {
    let report = run_presend_fsync_regression(5_555).expect("fsync regression");
    assert!(
        report.passed(),
        "S4 regression failed: {:?}",
        report.violations
    );
    assert!(report.presend_fsync_delays >= 1);
    assert!(
        report.lease_renewals >= 1,
        "expected proactive lease renewal under fsync delay"
    );
    assert!(
        report.backup_0rtt_reads >= 1,
        "expected 0-RTT backup reads despite 80ms fsync delay"
    );
    assert!(!report.lease_samples.is_empty());
    for s in &report.lease_samples {
        assert!(s.t_p_send_us <= s.t_a_recv_us);
    }
}

#[cfg(feature = "cluster-actor")]
#[test]
fn all_6_bug_mutations_are_deterministically_caught_within_32_seeds() {
    let results = verify_all_mutations(32).expect("mutation verification");
    assert_eq!(results.len(), VoprBugMutation::ALL.len());
    for res in &results {
        assert!(
            res.caught && res.seeds_to_catch >= 1 && res.seeds_to_catch <= 32,
            "mutation {} NOT caught cleanly: {res:?}",
            res.mutation_name
        );
    }
}

// ---------------------------------------------------------------------------
// cluster-raft VOPR Tests
// ---------------------------------------------------------------------------

#[cfg(feature = "cluster-raft")]
#[test]
fn raft_storage_injector_exercises_all_8_fault_classes_without_corrupt_id() {
    assert!(!StorageFaultClass::CorruptId.is_raft_supported());
    assert_eq!(StorageFaultClass::RAFT_ALL.len(), 8);
    assert!(StorageFaultClass::RAFT_ALL
        .iter()
        .all(|c| *c != StorageFaultClass::CorruptId));

    let records = run_all_raft_storage_fault_checks(900).expect("raft storage fault checks");
    for class in StorageFaultClass::RAFT_ALL {
        assert!(
            records.iter().any(|r| r.fault_class == class),
            "missing fault record for {class:?}"
        );
    }

    // Explicitly verify CorruptId is rejected on Raft storage.
    let mut disk = SimRaftDiskCluster::new(999, 3, &[1, 2, 3]).expect("open raft disk");
    assert!(disk
        .inject_permanent_corruption(1, StorageFaultClass::CorruptId, false)
        .is_err());
}

#[cfg(feature = "cluster-raft")]
#[test]
fn raft_replay_determinism_holds_across_all_6_cells() {
    for (p_idx, &profile) in VoprProfile::ALL.iter().enumerate() {
        for (t_idx, &topology) in VoprTopology::ALL.iter().enumerate() {
            let seed = 200 + (p_idx as u64) * 10 + (t_idx as u64);
            let cfg1 = SimConfig::with_backend(seed, VoprBackendMode::Raft, profile, topology);
            let cfg2 = cfg1.clone();
            let r1 = run_raft_simulation(cfg1).expect("raft run 1");
            let r2 = run_raft_simulation(cfg2).expect("raft run 2");
            assert!(
                r1.passed(),
                "raft run 1 failed for {profile:?}/{topology:?}: violations={:?} liveness={:?}",
                r1.violations,
                r1.liveness
            );
            assert!(r1.replay_digest.starts_with("xxh3:"));
            assert_eq!(
                r1.replay_digest, r2.replay_digest,
                "raft digest mismatch for {profile:?}/{topology:?}"
            );
            assert_eq!(
                r1.ticks, r2.ticks,
                "raft tick mismatch for {profile:?}/{topology:?}"
            );
            assert_eq!(r1.corrupt_votes_cast, 0);
            assert_eq!(r1.lost_acked_writes, 0);
            assert!(r1.post_heal_read_index_reads >= 1);
            assert!(r1.liveness.post_heal_writes >= 1);
            assert_eq!(r1.liveness.core_divergent_replicas, 0);
            if profile == VoprProfile::CityBreeze {
                assert_eq!(
                    r1.corrupt_quarantines, 0,
                    "city-breeze must have zero permanent quarantines"
                );
            }
        }
    }
}

#[cfg(feature = "cluster-raft")]
#[test]
fn raft_6_cell_campaign_hits_non_vacuous_faults_and_snapshot_catchups() {
    let reports = run_raft_campaign(2, 1).expect("raft 12-run campaign");
    assert_eq!(reports.len(), 12);

    let mut rd_drops = 0u64;
    let mut rd_asym = 0u64;
    let mut rd_torn = 0u64;
    let mut rd_corrupt = 0u64;
    let mut rd_reboots = 0u64;
    let mut ra_drops = 0u64;
    let mut ra_asym = 0u64;
    let mut ra_torn = 0u64;
    let mut ra_corrupt = 0u64;
    let mut ra_reboots = 0u64;
    let mut ra_snap_catchups = 0u64;

    for r in &reports {
        assert!(
            r.passed(),
            "raft seed={} profile={} topo={} failed: violations={:?} liveness={:?}",
            r.seed,
            r.profile,
            r.topology,
            r.violations,
            r.liveness
        );
        assert_eq!(r.corrupt_votes_cast, 0);
        assert_eq!(r.lost_acked_writes, 0);
        assert_eq!(r.liveness.core_divergent_replicas, 0);
        assert!(r.liveness.post_heal_writes >= 1);
        assert!(r.post_heal_read_index_reads >= 1);
        assert!(r.liveness.heal_elapsed_ms <= 1_000);
        assert!(!r.raft_election_samples.is_empty());
        assert!(!r.raft_commit_samples.is_empty());
        assert!(!r.raft_read_index_samples.is_empty());

        if r.profile == "city-breeze" {
            assert_eq!(r.corrupt_quarantines, 0);
        } else if r.profile == "red-desert" {
            rd_drops += r.packets_dropped;
            rd_asym += r.asymmetric_partitions;
            rd_torn += r.torn_tails_truncated;
            rd_corrupt += r.corrupt_quarantines;
            rd_reboots += r.reboots;
        } else if r.profile == "radioactive" {
            ra_drops += r.packets_dropped;
            ra_asym += r.asymmetric_partitions;
            ra_torn += r.torn_tails_truncated;
            ra_corrupt += r.corrupt_quarantines;
            ra_reboots += r.reboots;
            ra_snap_catchups += r.raft_snapshot_catchups;
        }
    }

    assert!(rd_drops > 0 && rd_asym > 0 && rd_torn > 0 && rd_corrupt > 0 && rd_reboots > 0);
    assert!(ra_drops > 0 && ra_asym > 0 && ra_torn > 0 && ra_corrupt > 0 && ra_reboots > 0);
    assert!(
        ra_snap_catchups >= 1,
        "expected >= 1 real snapshot catch-up on radioactive Raft runs"
    );
}

#[cfg(feature = "cluster-raft")]
#[test]
fn all_6_raft_bug_mutations_are_deterministically_caught() {
    let results = verify_all_raft_mutations(16).expect("raft mutation verification");
    assert_eq!(results.len(), RaftBugMutation::ALL.len());
    for res in &results {
        assert!(
            res.caught && res.seeds_to_catch >= 1 && res.seeds_to_catch <= 16,
            "raft mutation {} NOT caught cleanly: {res:?}",
            res.mutation_name
        );
    }
}

// ---------------------------------------------------------------------------
// Dual-mode parity test
// ---------------------------------------------------------------------------

#[cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]
#[test]
fn dual_mode_dispatch_and_jsonl_facts_emit_both_backends() {
    let actor_cfg = SimConfig::with_backend(
        7,
        VoprBackendMode::Actor,
        VoprProfile::Radioactive,
        VoprTopology::Rf3MultiAz,
    );
    let raft_cfg = SimConfig::with_backend(
        7,
        VoprBackendMode::Raft,
        VoprProfile::Radioactive,
        VoprTopology::Rf3MultiAz,
    );
    let mut actor_rep = dispatch_simulation(actor_cfg.clone()).expect("actor dispatch");
    let raft_rep = dispatch_simulation(raft_cfg).expect("raft dispatch");
    assert!(
        actor_rep.passed(),
        "actor violations: {:?}",
        actor_rep.violations
    );
    assert!(
        raft_rep.passed(),
        "raft violations: {:?}",
        raft_rep.violations
    );
    assert_eq!(actor_rep.backend_kw, ":cluster-actor");
    assert_eq!(raft_rep.backend_kw, ":cluster-raft");
    assert!(actor_rep.backup_0rtt_reads > 0 || actor_rep.primary_0rtt_reads > 0);
    assert!(raft_rep.raft_read_index_reads > 0);
    assert!(raft_rep.raft_elections > 0);
    assert!(raft_rep.raft_commits > 0);

    let tmp_facts = std::env::temp_dir().join(format!(
        "hkvsim-dual-facts-test-{}.jsonl",
        std::process::id()
    ));
    let lines = emit_axiom_jsonl_facts(&[actor_rep.clone(), raft_rep.clone()], &[], &tmp_facts)
        .expect("emit dual facts without replay witness");
    let text = std::fs::read_to_string(&tmp_facts).expect("read dual facts");
    assert!(lines >= 10);
    assert!(!text.contains("seed-replay-check"));
    assert!(text.contains(":cluster-actor"));
    assert!(text.contains(":cluster-raft"));
    assert!(text.contains("raft-election-check"));
    assert!(text.contains("raft-commit-check"));
    assert!(text.contains("raft-read-index-check"));

    let actor_rep2 = dispatch_simulation(actor_cfg).expect("actor replay dispatch");
    actor_rep.record_replay_witness(&actor_rep2);
    let lines_with_replay = emit_axiom_jsonl_facts(&[actor_rep, raft_rep], &[], &tmp_facts)
        .expect("emit dual facts with replay witness");
    let text_with_replay = std::fs::read_to_string(&tmp_facts).expect("read dual facts replay");
    let _ = std::fs::remove_file(&tmp_facts);
    assert_eq!(lines_with_replay, lines + 1);
    assert!(text_with_replay.contains("seed-replay-check"));
}
