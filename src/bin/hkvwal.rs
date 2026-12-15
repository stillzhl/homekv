use std::fmt::Display;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use homekv::raft_storage::{
    inspect_wal_dir, WalInspectionReport, WalSegmentChecksumStatus, WalVerifyStatus,
};

#[derive(Parser)]
#[command(
    name = "hkvwal",
    about = "Read-only offline inspection and verification for HomeKV Raft WAL directories"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Inspect WAL metadata, segment inventory, record counts, and checksums without mutating disk.
    Inspect {
        /// Path to the per-group Raft WAL directory.
        dir: PathBuf,
        /// Emit machine-readable JSON instead of plain text.
        #[arg(long)]
        json: bool,
    },
    /// Verify metadata inventory against segment files and distinguish torn tails from corruption.
    Verify {
        /// Path to the per-group Raft WAL directory.
        dir: PathBuf,
        /// Emit machine-readable JSON instead of plain text.
        #[arg(long)]
        json: bool,
    },
}

fn fmt_opt<T: Display>(value: Option<&T>) -> String {
    match value {
        Some(v) => v.to_string(),
        None => "none".to_string(),
    }
}

fn status_str(status: &WalVerifyStatus) -> &'static str {
    match status {
        WalVerifyStatus::Ok => "ok",
        WalVerifyStatus::TornTail => "torn_tail",
        WalVerifyStatus::Corrupt => "corrupt",
    }
}

fn checksum_str(status: &WalSegmentChecksumStatus) -> &'static str {
    match status {
        WalSegmentChecksumStatus::Ok => "ok",
        WalSegmentChecksumStatus::TornTail => "torn_tail",
        WalSegmentChecksumStatus::Corrupt => "corrupt",
        WalSegmentChecksumStatus::Missing => "missing",
    }
}

fn print_plain(report: &WalInspectionReport) {
    println!("directory={}", report.directory);
    println!("status={}", status_str(&report.status));
    let m = &report.metadata;
    print!(
        "meta exists={} valid={} size_bytes={} vote={} committed={} purged={} last_log_id={} inventory={} next_seq={}",
        m.exists,
        m.valid,
        m.size_bytes,
        fmt_opt(m.vote.as_ref()),
        fmt_opt(m.committed.as_ref()),
        fmt_opt(m.last_purged_log_id.as_ref()),
        fmt_opt(m.last_log_id.as_ref()),
        m.inventory_count,
        fmt_opt(m.next_seq.as_ref()),
    );
    if let Some(err) = &m.error {
        print!(" error={err:?}");
    }
    println!();

    for seg in &report.segments {
        let range = match (seg.first_index, seg.last_index) {
            (Some(first), Some(last)) => format!("{first}..{last}"),
            _ => "none".to_string(),
        };
        print!(
            "segment seq={} file={} sealed={} range={} records={} unacked={} size_bytes={} valid_bytes={} trailing_bytes={} checksum={}",
            seg.seq,
            seg.file_name,
            seg.sealed,
            range,
            seg.record_count,
            seg.unacknowledged_records,
            seg.size_bytes,
            seg.valid_bytes,
            seg.trailing_bytes,
            checksum_str(&seg.checksum_status),
        );
        if let Some(detail) = &seg.detail {
            print!(" detail={detail:?}");
        }
        println!();
    }

    for orphan in &report.orphan_segments {
        println!("orphan_segment={orphan}");
    }
    for tmp in &report.staging_files {
        println!("staging_file={tmp}");
    }
    for torn in &report.torn_tail_candidates {
        println!("torn_tail_candidate={torn}");
    }
    for finding in &report.corruption_findings {
        println!("corruption={finding:?}");
    }
}

fn print_report(report: &WalInspectionReport, json: bool) {
    if json {
        let encoded = serde_json::to_string_pretty(report).expect("serialize WAL report");
        println!("{encoded}");
    } else {
        print_plain(report);
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Command::Inspect { dir, json } => match inspect_wal_dir(&dir) {
            Ok(report) => {
                print_report(&report, json);
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("hkvwal inspect failed for {}: {err}", dir.display());
                ExitCode::from(1)
            }
        },
        Command::Verify { dir, json } => match inspect_wal_dir(&dir) {
            Ok(report) => {
                print_report(&report, json);
                match report.status {
                    WalVerifyStatus::Ok | WalVerifyStatus::TornTail => ExitCode::SUCCESS,
                    WalVerifyStatus::Corrupt => ExitCode::from(2),
                }
            }
            Err(err) => {
                eprintln!("hkvwal verify failed for {}: {err}", dir.display());
                ExitCode::from(1)
            }
        },
    }
}
