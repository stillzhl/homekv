//! `hkvsim` — Deterministic VOPR-style failure simulator CLI for HomeKV.
//!
//! Supports both `cluster-actor` and `cluster-raft` replication backends,
//! compiling cleanly with a clear error message in `single-node` builds.

use std::process::ExitCode;

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
use std::path::PathBuf;

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
use clap::Parser;
#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
use homekv::cluster::sim::{
    dispatch_simulation, emit_axiom_jsonl_facts, MutationCatchResult, SimConfig, VoprBackendMode,
    VoprProfile, VoprRunReport, VoprTopology,
};
#[cfg(feature = "cluster-actor")]
use homekv::cluster::sim::{run_campaign, run_presend_fsync_regression, verify_all_mutations};
#[cfg(feature = "cluster-raft")]
use homekv::cluster::sim::{run_raft_campaign, verify_all_raft_mutations};

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
#[derive(Parser, Debug)]
#[command(
    name = "hkvsim",
    about = "Deterministic single-threaded VOPR failure simulator for HomeKV (cluster-actor & cluster-raft)"
)]
struct Args {
    /// Backend mode: cluster-actor, cluster-raft, all, or both (runs every compiled backend).
    #[arg(long, default_value = "all")]
    backend: String,

    /// Starting u64 seed for simulation replay or campaign sweeps.
    #[arg(long, default_value_t = 1)]
    seed: u64,

    /// Fault profile: city-breeze, red-desert, radioactive (or "all" with --seeds).
    #[arg(long, default_value = "radioactive")]
    profile: String,

    /// Replica topology: rf3-multi-az, rf5-multi-region (or "all" with --seeds).
    #[arg(long, default_value = "rf3-multi-az")]
    topology: String,

    /// Total number of seeds per backend (when profile/topology=all, sweeps all 6 cells).
    #[arg(long, default_value_t = 1)]
    seeds: usize,

    /// Verify bit-for-bit seed replay determinism (runs every seed twice).
    #[arg(long, default_value_t = false)]
    verify_replay: bool,

    /// Sweep all compiled negative-control mutations (6 Actor and/or 6 Raft) and assert all caught.
    #[arg(long, default_value_t = false)]
    verify_mutations: bool,

    /// Maximum seeds per mutation during --verify-mutations.
    #[arg(long, default_value_t = 32)]
    max_mutation_seeds: usize,

    /// Also run the disk-fsync pre-send delay regression check (S4, cluster-actor).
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

    /// Print machine-readable JSON summary to stdout.
    #[arg(long, default_value_t = false)]
    json: bool,
}

#[cfg(not(any(feature = "cluster-actor", feature = "cluster-raft")))]
fn main() -> ExitCode {
    eprintln!(
        "hkvsim requires at least one distributed backend feature enabled \
         (`--features cluster-actor` and/or `--features cluster-raft`)."
    );
    ExitCode::FAILURE
}

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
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

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
fn resolve_backends(raw: &str) -> Result<Vec<VoprBackendMode>, String> {
    if matches!(raw, "all" | "both") {
        let modes = VoprBackendMode::compiled_modes();
        if modes.is_empty() {
            return Err("no distributed backend features compiled".into());
        }
        Ok(modes)
    } else {
        Ok(vec![VoprBackendMode::parse_cli(raw)?])
    }
}

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
fn execute(args: &Args) -> Result<(), String> {
    let backends = resolve_backends(&args.backend)?;
    let emit_trace = args.emit_trace_json.is_some();
    let mut reports: Vec<VoprRunReport> = Vec::new();
    let mut mutations: Vec<MutationCatchResult> = Vec::new();
    let mut failures = 0usize;

    for &backend in &backends {
        let mut b_reports = run_backend_reports(args, backend, emit_trace)?;
        if args.verify_replay || args.emit_facts.is_some() {
            verify_backend_replay(args, backend, &mut b_reports)?;
        }

        let mut b_failures = 0usize;
        let mut b_states = 0u64;
        let mut b_ops = 0u64;
        let mut b_drops = 0u64;
        let mut b_asym = 0u64;
        let mut b_torn = 0u64;
        let mut b_corrupt = 0u64;
        let mut b_0rtt_backup = 0u64;
        let mut b_ri_reads = 0u64;
        let mut b_snap_catchups = 0u64;

        for r in &b_reports {
            b_states += r.states_explored;
            b_ops += r.ops_completed;
            b_drops += r.packets_dropped;
            b_asym += r.asymmetric_partitions;
            b_torn += r.torn_tails_truncated;
            b_corrupt += r.permanent_corruptions;
            b_0rtt_backup += r.backup_0rtt_reads;
            b_ri_reads += r.raft_read_index_reads;
            b_snap_catchups += r.raft_snapshot_catchups;
            if !r.passed() {
                b_failures += 1;
                eprintln!(
                    "FAIL backend={} seed={} profile={} topo={} violations={} healed={}",
                    r.backend,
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
        failures += b_failures;

        if !args.json {
            println!(
                "hkvsim [{}]: runs={} passed={} failed={} states={} ops_completed={} backup_0rtt_reads={} read_index_reads={} snap_catchups={} drops={} asym_parts={} torn_truncated={} permanent_corrupts={} replay_verified={}",
                backend.as_cli_name(),
                b_reports.len(),
                b_reports.len() - b_failures,
                b_failures,
                b_states,
                b_ops,
                b_0rtt_backup,
                b_ri_reads,
                b_snap_catchups,
                b_drops,
                b_asym,
                b_torn,
                b_corrupt,
                args.verify_replay || args.emit_facts.is_some()
            );
            if b_reports.len() == 1 {
                let r = &b_reports[0];
                println!(
                    "  seed={} profile={} topo={} digest={} ticks={} states={} heal_ms={} divergent={} post_heal_writes={} post_heal_0rtt_reads={} post_heal_ri_reads={} wal_snaps={} wal_compactions={}",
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
                    r.post_heal_read_index_reads,
                    r.wal_snapshots_saved,
                    r.wal_compactions,
                );
            }
        }

        reports.append(&mut b_reports);
    }

    if args.verify_mutations {
        for &backend in &backends {
            let b_muts = run_backend_mutations(backend, args.max_mutation_seeds)?;
            for m in &b_muts {
                if !args.json {
                    println!(
                        "  mutation [{}] {:44} caught={} seeds={} catch_seed={:?} category={:?}",
                        backend.as_cli_name(),
                        m.mutation_name,
                        m.caught,
                        m.seeds_to_catch,
                        m.catch_seed,
                        m.violation_category
                    );
                }
                if !m.caught {
                    failures += 1;
                }
            }
            mutations.extend(b_muts);
        }
    }

    #[cfg_attr(not(feature = "cluster-actor"), allow(unused_mut))]
    let mut fsync_ok: Option<bool> = None;
    if args.verify_fsync_regression {
        #[cfg(feature = "cluster-actor")]
        if backends.contains(&VoprBackendMode::Actor) {
            let fsync_rep = run_presend_fsync_regression(args.seed)?;
            let passed = fsync_rep.passed()
                && fsync_rep.backup_0rtt_reads > 0
                && fsync_rep.lease_renewals > 0;
            fsync_ok = Some(passed);
            if !args.json {
                println!(
                    "  fsync_s4_regression [actor] seed={} passed={} presend_delays={} lease_renewals={} backup_0rtt_reads={} lease_samples={}",
                    fsync_rep.seed,
                    fsync_rep.passed(),
                    fsync_rep.presend_fsync_delays,
                    fsync_rep.lease_renewals,
                    fsync_rep.backup_0rtt_reads,
                    fsync_rep.lease_samples.len()
                );
            }
            if !passed {
                return Err("fsync S4 regression failed".into());
            }
        }
        #[cfg(not(feature = "cluster-actor"))]
        if !args.json {
            println!("  fsync_s4_regression skipped (cluster-actor not enabled in this build)");
        }
    }

    let mut emitted_fact_lines: Option<usize> = None;
    if let Some(path) = &args.emit_facts {
        let lines = emit_axiom_jsonl_facts(&reports, &mutations, path)?;
        emitted_fact_lines = Some(lines);
        if !args.json {
            println!(
                "  emitted {lines} Axiom JSONL fact tuples to {}",
                path.display()
            );
        }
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
        if !args.json {
            println!("  emitted trace JSON to {}", path.display());
        }
    }

    if args.json {
        let summary = serde_json::json!({
            "backends": backends.iter().map(|b| b.as_cli_name()).collect::<Vec<_>>(),
            "runs": reports.len(),
            "failures": failures,
            "states_explored": reports.iter().map(|r| r.states_explored).sum::<u64>(),
            "mutations_total": mutations.len(),
            "mutations_caught": mutations.iter().filter(|m| m.caught).count(),
            "fsync_s4_passed": fsync_ok,
            "emitted_fact_lines": emitted_fact_lines,
        });
        println!(
            "{}",
            serde_json::to_string_pretty(&summary)
                .map_err(|e| format!("serialize json summary: {e}"))?
        );
    }

    if failures > 0 {
        Err(format!("{failures} simulation/mutation failure(s)"))
    } else {
        Ok(())
    }
}

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
fn run_backend_reports(
    args: &Args,
    backend: VoprBackendMode,
    emit_trace: bool,
) -> Result<Vec<VoprRunReport>, String> {
    if args.profile == "all" || args.topology == "all" {
        let per_cell = (args.seeds / 6).max(1);
        if emit_trace {
            let mut out = Vec::with_capacity(per_cell * 6);
            for (p_idx, &profile) in VoprProfile::ALL.iter().enumerate() {
                for (t_idx, &topology) in VoprTopology::ALL.iter().enumerate() {
                    for s in 0..per_cell {
                        let seed =
                            args.seed + (p_idx as u64) * 1_000 + (t_idx as u64) * 100 + (s as u64);
                        let mut cfg = SimConfig::with_backend(seed, backend, profile, topology);
                        cfg.fsync = args.fsync;
                        cfg.enable_trace_events = true;
                        out.push(dispatch_simulation(cfg)?);
                    }
                }
            }
            Ok(out)
        } else {
            match backend {
                VoprBackendMode::Actor => {
                    #[cfg(feature = "cluster-actor")]
                    {
                        run_campaign(per_cell, args.seed, args.fsync)
                    }
                    #[cfg(not(feature = "cluster-actor"))]
                    {
                        Err("cluster-actor not enabled".into())
                    }
                }
                VoprBackendMode::Raft => {
                    #[cfg(feature = "cluster-raft")]
                    {
                        run_raft_campaign(per_cell, args.seed)
                    }
                    #[cfg(not(feature = "cluster-raft"))]
                    {
                        Err("cluster-raft not enabled".into())
                    }
                }
            }
        }
    } else {
        let profile = VoprProfile::parse_cli(&args.profile)?;
        let topology = VoprTopology::parse_cli(&args.topology)?;
        let mut out = Vec::with_capacity(args.seeds.max(1));
        for s in 0..args.seeds.max(1) {
            let seed = args.seed + (s as u64);
            let mut cfg = SimConfig::with_backend(seed, backend, profile, topology);
            cfg.fsync = args.fsync;
            cfg.enable_trace_events = emit_trace;
            out.push(dispatch_simulation(cfg)?);
        }
        Ok(out)
    }
}

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
fn verify_backend_replay(
    args: &Args,
    backend: VoprBackendMode,
    reports: &mut [VoprRunReport],
) -> Result<(), String> {
    for r in reports {
        let profile = VoprProfile::parse_cli(&r.profile)?;
        let topology = VoprTopology::parse_cli(&r.topology)?;
        let mut cfg = SimConfig::with_backend(r.seed, backend, profile, topology);
        cfg.fsync = args.fsync;
        let second = dispatch_simulation(cfg)?;
        r.record_replay_witness(&second);
        if r.replay_digest != second.replay_digest || r.ticks != second.ticks {
            return Err(format!(
                "replay mismatch backend={} seed={} profile={} topo={}: run1=({}, {}) run2=({}, {})",
                backend.as_cli_name(),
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
    Ok(())
}

#[cfg(any(feature = "cluster-actor", feature = "cluster-raft"))]
fn run_backend_mutations(
    backend: VoprBackendMode,
    max_seeds: usize,
) -> Result<Vec<MutationCatchResult>, String> {
    match backend {
        VoprBackendMode::Actor => {
            #[cfg(feature = "cluster-actor")]
            {
                verify_all_mutations(max_seeds)
            }
            #[cfg(not(feature = "cluster-actor"))]
            {
                Err("cluster-actor not enabled".into())
            }
        }
        VoprBackendMode::Raft => {
            #[cfg(feature = "cluster-raft")]
            {
                verify_all_raft_mutations(max_seeds)
            }
            #[cfg(not(feature = "cluster-raft"))]
            {
                Err("cluster-raft not enabled".into())
            }
        }
    }
}
