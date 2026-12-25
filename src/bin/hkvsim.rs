//! `hkvsim` — Deterministic VOPR-style failure simulator CLI for HomeKV.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use homekv::cluster::actor::sim::{
    emit_axiom_jsonl_facts, run_campaign, run_presend_fsync_regression, run_simulation,
    verify_all_mutations, MutationCatchResult, SimConfig, VoprProfile, VoprRunReport, VoprTopology,
};

#[derive(Parser, Debug)]
#[command(
    name = "hkvsim",
    about = "Deterministic single-threaded VOPR failure simulator for HomeKV cluster-actor"
)]
struct Args {
    /// Starting u64 seed for simulation replay or campaign sweeps.
    #[arg(long, default_value_t = 1)]
    seed: u64,

    /// Fault profile: city-breeze, red-desert, radioactive (or "all" with --seeds).
    #[arg(long, default_value = "radioactive")]
    profile: String,

    /// Replica topology: rf3-multi-az, rf5-multi-region (or "all" with --seeds).
    #[arg(long, default_value = "rf3-multi-az")]
    topology: String,

    /// Total number of seeds to run (when > 1 and profile/topology=all, sweeps all 6 cells).
    #[arg(long, default_value_t = 1)]
    seeds: usize,

    /// Verify bit-for-bit seed replay determinism (runs every seed twice).
    #[arg(long, default_value_t = false)]
    verify_replay: bool,

    /// Sweep all 6 negative-control VoprBugMutations and assert oracle catches all.
    #[arg(long, default_value_t = false)]
    verify_mutations: bool,

    /// Maximum seeds per mutation during --verify-mutations.
    #[arg(long, default_value_t = 32)]
    max_mutation_seeds: usize,

    /// Also run the disk-fsync pre-send delay regression check (S4).
    #[arg(long, default_value_t = false)]
    verify_fsync_regression: bool,

    /// Enable real fsync calls on ActorWalStore (slower, tests real fsync path).
    #[arg(long, default_value_t = false)]
    fsync: bool,

    /// Write Axiom-compatible JSONL trace facts (`axiom ingest --kind jsonl-facts`).
    #[arg(long)]
    emit_facts: Option<PathBuf>,

    /// Write full JSON run report(s) including timeline trace events (for HTML visualizer).
    #[arg(long)]
    emit_trace_json: Option<PathBuf>,
}

fn main() -> ExitCode {
    let args = Args::parse();
    match execute(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("hkvsim FAILED: {err}");
            ExitCode::FAILURE
        }
    }
}

fn execute(args: &Args) -> Result<(), String> {
    let emit_trace = args.emit_trace_json.is_some();
    let mut reports: Vec<VoprRunReport> = Vec::new();

    if args.profile == "all" || args.topology == "all" {
        let per_cell = (args.seeds / 6).max(1);
        if emit_trace {
            for (p_idx, &profile) in VoprProfile::ALL.iter().enumerate() {
                for (t_idx, &topology) in VoprTopology::ALL.iter().enumerate() {
                    for s in 0..per_cell {
                        let seed =
                            args.seed + (p_idx as u64) * 1_000 + (t_idx as u64) * 100 + (s as u64);
                        let mut cfg = SimConfig::new(seed, profile, topology);
                        cfg.fsync = args.fsync;
                        cfg.enable_trace_events = true;
                        reports.push(run_simulation(cfg)?);
                    }
                }
            }
        } else {
            reports = run_campaign(per_cell, args.seed, args.fsync)?;
        }
    } else {
        let profile = VoprProfile::parse_cli(&args.profile)?;
        let topology = VoprTopology::parse_cli(&args.topology)?;
        for s in 0..args.seeds.max(1) {
            let seed = args.seed + (s as u64);
            let mut cfg = SimConfig::new(seed, profile, topology);
            cfg.fsync = args.fsync;
            cfg.enable_trace_events = emit_trace;
            let report = run_simulation(cfg.clone())?;
            if args.verify_replay {
                let second = run_simulation(cfg)?;
                if report.replay_digest != second.replay_digest || report.ticks != second.ticks {
                    return Err(format!(
                        "replay mismatch seed={seed}: run1=({}, {}) run2=({}, {})",
                        report.replay_digest, report.ticks, second.replay_digest, second.ticks
                    ));
                }
            }
            reports.push(report);
        }
    }

    if args.verify_replay && (args.profile == "all" || args.topology == "all") {
        for r in &reports {
            let profile = VoprProfile::parse_cli(&r.profile)?;
            let topology = VoprTopology::parse_cli(&r.topology)?;
            let mut cfg = SimConfig::new(r.seed, profile, topology);
            cfg.fsync = args.fsync;
            let second = run_simulation(cfg)?;
            if r.replay_digest != second.replay_digest || r.ticks != second.ticks {
                return Err(format!(
                    "replay mismatch seed={} profile={} topo={}: run1=({}, {}) run2=({}, {})",
                    r.seed,
                    r.profile,
                    r.topology,
                    r.replay_digest,
                    r.ticks,
                    second.replay_digest,
                    second.ticks
                ));
            }
        }
    }

    let mut failures = 0usize;
    let mut total_states = 0u64;
    let mut total_ops = 0u64;
    let mut total_drops = 0u64;
    let mut total_asym = 0u64;
    let mut total_torn = 0u64;
    let mut total_corrupt = 0u64;
    let mut total_0rtt_backup = 0u64;

    for r in &reports {
        total_states += r.states_explored;
        total_ops += r.ops_completed;
        total_drops += r.packets_dropped;
        total_asym += r.asymmetric_partitions;
        total_torn += r.torn_tails_truncated;
        total_corrupt += r.permanent_corruptions;
        total_0rtt_backup += r.backup_0rtt_reads;
        if !r.passed() {
            failures += 1;
            eprintln!(
                "FAIL seed={} profile={} topo={} violations={} healed={}",
                r.seed,
                r.profile,
                r.topology,
                r.violations.len(),
                r.liveness.healed
            );
            for v in &r.violations {
                eprintln!(
                    "  [tick {} @ {}ns] {}: {}",
                    v.tick, v.global_ns, v.category, v.detail
                );
            }
        }
    }

    println!(
        "hkvsim campaign: runs={} passed={} failed={} states={} ops_completed={} backup_0rtt_reads={} drops={} asym_parts={} torn_truncated={} permanent_corrupts={} replay_verified={}",
        reports.len(),
        reports.len() - failures,
        failures,
        total_states,
        total_ops,
        total_0rtt_backup,
        total_drops,
        total_asym,
        total_torn,
        total_corrupt,
        args.verify_replay
    );
    if reports.len() == 1 {
        let r = &reports[0];
        println!(
            "  seed={} profile={} topo={} digest={} ticks={} states={} heal_ms={} divergent={} post_heal_writes={} post_heal_0rtt_reads={} wal_segs_saved={} wal_compactions={} lease_samples={} reboot_samples={}",
            r.seed,
            r.profile,
            r.topology,
            r.replay_digest,
            r.ticks,
            r.states_explored,
            r.liveness.heal_elapsed_ms,
            r.liveness.core_divergent_replicas,
            r.liveness.post_heal_writes,
            r.liveness.post_heal_0rtt_reads,
            r.wal_snapshots_saved,
            r.wal_compactions,
            r.lease_samples.len(),
            r.reboot_samples.len()
        );
    }

    let mut mutations: Vec<MutationCatchResult> = Vec::new();
    if args.verify_mutations {
        mutations = verify_all_mutations(args.max_mutation_seeds)?;
        for m in &mutations {
            println!(
                "  mutation {:42} caught={} seeds={} catch_seed={:?} category={:?}",
                m.mutation_name, m.caught, m.seeds_to_catch, m.catch_seed, m.violation_category
            );
            if !m.caught {
                failures += 1;
            }
        }
    }

    if args.verify_fsync_regression {
        let fsync_rep = run_presend_fsync_regression(args.seed)?;
        println!(
            "  fsync_s4_regression seed={} passed={} presend_delays={} lease_renewals={} backup_0rtt_reads={} lease_samples={}",
            fsync_rep.seed,
            fsync_rep.passed(),
            fsync_rep.presend_fsync_delays,
            fsync_rep.lease_renewals,
            fsync_rep.backup_0rtt_reads,
            fsync_rep.lease_samples.len()
        );
        if !fsync_rep.passed() || fsync_rep.backup_0rtt_reads == 0 || fsync_rep.lease_renewals == 0
        {
            return Err("fsync S4 regression failed".into());
        }
    }

    if let Some(path) = &args.emit_facts {
        let lines = emit_axiom_jsonl_facts(&reports, &mutations, path)?;
        println!(
            "  emitted {lines} Axiom JSONL fact tuples to {}",
            path.display()
        );
    }

    if let Some(path) = &args.emit_trace_json {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| format!("create trace parent dir {}: {e}", parent.display()))?;
            }
        }
        let payload = serde_json::json!({
            "reports": reports,
            "mutations": mutations,
        });
        let text = serde_json::to_string_pretty(&payload)
            .map_err(|e| format!("serialize trace json: {e}"))?;
        std::fs::write(path, text)
            .map_err(|e| format!("write trace json {}: {e}", path.display()))?;
        println!("  emitted trace JSON to {}", path.display());
    }

    if failures > 0 {
        Err(format!("{failures} simulation/mutation failure(s)"))
    } else {
        Ok(())
    }
}
