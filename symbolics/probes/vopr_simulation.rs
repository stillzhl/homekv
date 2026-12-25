#![cfg(feature = "cluster-actor")]

use std::fs;
use std::path::Path;

use homekv::cluster::actor::sim::{
    run_presend_fsync_regression, run_simulation, verify_all_mutations, SimConfig, VoprBugMutation,
    VoprProfile, VoprTopology,
};

const SEEDS_PER_CELL: usize = 24;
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
}

impl CellSummary {
    fn to_edn(
        &self,
        profile: VoprProfile,
        topology: VoprTopology,
        mutations_caught: usize,
        mutations_total: usize,
        send_now_regression_ok: bool,
    ) -> String {
        format!(
            "{{:profile {} :topology {} :seeds-run {} :states-explored {} \
              :replay-digest-matched {} :linearizable-ok {} :stale-read-observed {} \
              :split-brain-observed {} :double-applied {} :corrupt-vote-cast {} \
              :silent-data-loss {} :packets-dropped {} :asymmetric-partitions {} \
              :torn-tails-truncated {} :storage-corruptions-quarantined {} \
              :reboots-completed {} :core-liveness-converged {} :post-heal-writes {} \
              :post-heal-0rtt-reads {} :mutations-caught {} :mutations-total {} \
              :send-now-regression-ok {}}}",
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
            mutations_caught,
            mutations_total,
            edn_bool(send_now_regression_ok),
        )
    }
}

#[test]
fn nomos_vopr_simulation_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");

    let mut_results = verify_all_mutations(32).expect("verify_all_mutations");
    let mutations_total = VoprBugMutation::ALL.len();
    let mutations_caught = mut_results.iter().filter(|m| m.caught).count();

    let fsync_rep = run_presend_fsync_regression(BASE_SEED).expect("run_presend_fsync_regression");
    let send_now_regression_ok =
        fsync_rep.passed() && fsync_rep.presend_fsync_delays > 0 && fsync_rep.backup_0rtt_reads > 0;

    let mut rows = Vec::with_capacity(VoprProfile::ALL.len() * VoprTopology::ALL.len());
    for (p_idx, &profile) in VoprProfile::ALL.iter().enumerate() {
        for (t_idx, &topology) in VoprTopology::ALL.iter().enumerate() {
            let mut summary = CellSummary {
                replay_digest_matched: true,
                linearizable_ok: true,
                core_liveness_converged: true,
                ..CellSummary::default()
            };
            for s in 0..SEEDS_PER_CELL {
                let seed = BASE_SEED + (p_idx as u64) * 1_000 + (t_idx as u64) * 100 + (s as u64);
                let report = run_simulation(SimConfig::new(seed, profile, topology))
                    .expect("run_simulation");
                // Re-run first seed of each cell to verify exact bit-for-bit replay determinism.
                if s == 0 {
                    let replay = run_simulation(SimConfig::new(seed, profile, topology))
                        .expect("replay run_simulation");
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
                        "wgl-linearizability" | "dirty-slot-read-exposed" => {
                            summary.stale_read_observed = true;
                            summary.linearizable_ok = false;
                        }
                        "split-brain-primary" | "short-reboot-quiet-guard" => {
                            summary.split_brain_observed = true;
                        }
                        "dedup-double-apply" => {
                            summary.double_applied = true;
                        }
                        "corrupt-vote-cast" => {
                            summary.corrupt_vote_cast = true;
                        }
                        "lost-acked-write" => {
                            summary.silent_data_loss = true;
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
                summary.post_heal_0rtt_reads += report.liveness.post_heal_0rtt_reads;
            }
            rows.push(summary.to_edn(
                profile,
                topology,
                mutations_caught,
                mutations_total,
                send_now_regression_ok,
            ));
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("vopr_simulation.edn"), body)
        .expect("write vopr_simulation.edn");
}
