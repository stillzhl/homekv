#![cfg(all(feature = "cluster-actor", feature = "cluster-raft"))]

use std::fs;
use std::path::Path;

use homekv::cluster::sim::{
    dispatch_simulation, run_presend_fsync_regression, verify_all_mutations,
    verify_all_raft_mutations, RaftBugMutation, SimConfig, VoprBackendMode, VoprBugMutation,
    VoprProfile, VoprTopology,
};

const ACTOR_SEEDS_PER_CELL: usize = 24;
const RAFT_SEEDS_PER_CELL: usize = 12;
const BASE_SEED: u64 = 1;

fn edn_str(s: &str) -> String {
    format!("{s:?}")
}

fn edn_bool(b: bool) -> &'static str {
    if b {
        "true"
    } else {
        "false"
    }
}

fn backend_model_name(mode: VoprBackendMode) -> &'static str {
    match mode {
        VoprBackendMode::Actor => "cluster-actor",
        VoprBackendMode::Raft => "cluster-raft",
    }
}

#[derive(Default)]
struct CellSummary {
    seeds_run: usize,
    states_explored: u64,
    replay_digest_matched: bool,
    linearizable_ok: bool,
    stale_read_observed: bool,
    split_brain_observed: bool,
    double_applied: bool,
    corrupt_vote_cast: bool,
    silent_data_loss: bool,
    packets_dropped: u64,
    asymmetric_partitions: u64,
    torn_tails_truncated: u64,
    storage_corruptions_quarantined: u64,
    reboots_completed: u64,
    core_liveness_converged: bool,
    post_heal_writes: u64,
    post_heal_0rtt_reads: u64,
    post_heal_read_index_reads: u64,
    snapshot_catchups_verified: u64,
}

impl CellSummary {
    fn to_edn(
        &self,
        backend: VoprBackendMode,
        profile: VoprProfile,
        topology: VoprTopology,
        mutations_caught: usize,
        mutations_total: usize,
        send_now_regression_ok: bool,
    ) -> String {
        format!(
            "{{:backend {} :profile {} :topology {} :seeds-run {} :states-explored {} \
              :replay-digest-matched {} :linearizable-ok {} :stale-read-observed {} \
              :split-brain-observed {} :double-applied {} :corrupt-vote-cast {} \
              :silent-data-loss {} :packets-dropped {} :asymmetric-partitions {} \
              :torn-tails-truncated {} :storage-corruptions-quarantined {} \
              :reboots-completed {} :core-liveness-converged {} :post-heal-writes {} \
              :post-heal-0rtt-reads {} :post-heal-read-index-reads {} \
              :snapshot-catchups-verified {} :mutations-caught {} :mutations-total {} \
              :send-now-regression-ok {}}}",
            edn_str(backend_model_name(backend)),
            edn_str(profile.as_cli_name()),
            edn_str(topology.as_cli_name()),
            self.seeds_run,
            self.states_explored,
            edn_bool(self.replay_digest_matched),
            edn_bool(self.linearizable_ok),
            edn_bool(self.stale_read_observed),
            edn_bool(self.split_brain_observed),
            edn_bool(self.double_applied),
            edn_bool(self.corrupt_vote_cast),
            edn_bool(self.silent_data_loss),
            self.packets_dropped,
            self.asymmetric_partitions,
            self.torn_tails_truncated,
            self.storage_corruptions_quarantined,
            self.reboots_completed,
            edn_bool(self.core_liveness_converged),
            self.post_heal_writes,
            self.post_heal_0rtt_reads,
            self.post_heal_read_index_reads,
            self.snapshot_catchups_verified,
            mutations_caught,
            mutations_total,
            edn_bool(send_now_regression_ok),
        )
    }
}

#[test]
fn nomos_vopr_simulation_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");

    let actor_mut_results = verify_all_mutations(32).expect("verify_all_mutations");
    let actor_mutations_total = VoprBugMutation::ALL.len();
    let actor_mutations_caught = actor_mut_results.iter().filter(|m| m.caught).count();

    let raft_mut_results = verify_all_raft_mutations(32).expect("verify_all_raft_mutations");
    let raft_mutations_total = RaftBugMutation::ALL.len();
    let raft_mutations_caught = raft_mut_results.iter().filter(|m| m.caught).count();

    let fsync_rep = run_presend_fsync_regression(BASE_SEED).expect("run_presend_fsync_regression");
    let actor_send_now_regression_ok =
        fsync_rep.passed() && fsync_rep.presend_fsync_delays > 0 && fsync_rep.backup_0rtt_reads > 0;

    let mut rows = Vec::with_capacity(
        VoprBackendMode::ALL.len() * VoprProfile::ALL.len() * VoprTopology::ALL.len(),
    );

    for &backend in &VoprBackendMode::ALL {
        let (seeds_per_cell, mutations_caught, mutations_total, send_now_regression_ok) =
            match backend {
                VoprBackendMode::Actor => (
                    ACTOR_SEEDS_PER_CELL,
                    actor_mutations_caught,
                    actor_mutations_total,
                    actor_send_now_regression_ok,
                ),
                VoprBackendMode::Raft => (
                    RAFT_SEEDS_PER_CELL,
                    raft_mutations_caught,
                    raft_mutations_total,
                    false,
                ),
            };

        for (p_idx, &profile) in VoprProfile::ALL.iter().enumerate() {
            for (t_idx, &topology) in VoprTopology::ALL.iter().enumerate() {
                let mut summary = CellSummary {
                    replay_digest_matched: true,
                    linearizable_ok: true,
                    core_liveness_converged: true,
                    ..CellSummary::default()
                };
                for s in 0..seeds_per_cell {
                    let seed =
                        BASE_SEED + (p_idx as u64) * 1_000 + (t_idx as u64) * 100 + (s as u64);
                    let report = dispatch_simulation(SimConfig::with_backend(
                        seed, backend, profile, topology,
                    ))
                    .expect("dispatch_simulation");
                    // Re-run first seed of each cell to verify exact bit-for-bit replay determinism.
                    if s == 0 {
                        let replay = dispatch_simulation(SimConfig::with_backend(
                            seed, backend, profile, topology,
                        ))
                        .expect("replay dispatch_simulation");
                        if replay.replay_digest != report.replay_digest
                            || replay.ticks != report.ticks
                            || report.ticks == 0
                        {
                            summary.replay_digest_matched = false;
                        }
                    }
                    summary.seeds_run += 1;
                    summary.states_explored += report.states_explored;
                    if report.lin_history.status_kw != ":linearizable"
                        || report.lin_history.invariant_violations > 0
                    {
                        summary.linearizable_ok = false;
                    }
                    for v in &report.violations {
                        match v.category.as_str() {
                            "wgl-linearizability"
                            | "dirty-slot-read-exposed"
                            | "raft-read-index-check"
                            | "lease-skew-chain"
                            | "clock-rate-out-of-bounds" => {
                                summary.stale_read_observed = true;
                                summary.linearizable_ok = false;
                            }
                            "dual-active-leased-primary"
                            | "duplicate-fence-primary"
                            | "raft-dual-leader-same-term"
                            | "short-reboot-quiet-guard"
                            | "reboot-guard-rounding"
                            | "raft-election-check"
                            | "raft-commit-check" => {
                                summary.split_brain_observed = true;
                                summary.linearizable_ok = false;
                            }
                            "duplicate-token-execution" => {
                                summary.double_applied = true;
                                summary.linearizable_ok = false;
                            }
                            "corrupt-vote-cast" | "storage-minority-cap-exceeded" => {
                                summary.corrupt_vote_cast = true;
                            }
                            "lost-acked-write-slot"
                            | "lost-acked-write-recovery"
                            | "durable-before-promise"
                            | "raft-snapshot-install-check" => {
                                summary.silent_data_loss = true;
                            }
                            "liveness-heal-failed" => {
                                summary.core_liveness_converged = false;
                            }
                            _ => {
                                summary.linearizable_ok = false;
                            }
                        }
                    }
                    if report.corrupt_votes_cast > 0 {
                        summary.corrupt_vote_cast = true;
                    }
                    if report.lost_acked_writes > 0 {
                        summary.silent_data_loss = true;
                    }
                    summary.packets_dropped += report.packets_dropped;
                    summary.asymmetric_partitions += report.asymmetric_partitions;
                    summary.torn_tails_truncated += report.torn_tails_truncated;
                    summary.storage_corruptions_quarantined += report.corrupt_quarantines;
                    summary.reboots_completed += report.reboots;
                    if !report.liveness.healed || report.liveness.core_divergent_replicas > 0 {
                        summary.core_liveness_converged = false;
                    }
                    summary.post_heal_writes += report.liveness.post_heal_writes;
                    match backend {
                        VoprBackendMode::Actor => {
                            summary.post_heal_0rtt_reads += report.liveness.post_heal_0rtt_reads;
                        }
                        VoprBackendMode::Raft => {
                            summary.post_heal_read_index_reads += report.post_heal_read_index_reads;
                            summary.snapshot_catchups_verified += report.raft_snapshot_catchups;
                        }
                    }
                }
                rows.push(summary.to_edn(
                    backend,
                    profile,
                    topology,
                    mutations_caught,
                    mutations_total,
                    send_now_regression_ok,
                ));
            }
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("vopr_simulation.edn"), body)
        .expect("write vopr_simulation.edn");
}
