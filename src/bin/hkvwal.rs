use std::path::Path;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand, ValueEnum};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum EngineChoice {
    /// Automatically detect Raft (`meta` / `wal/` `HKVWAL01`/`HKVMTA01`) vs Actor (`streams/` / `HKVA*`).
    Auto,
    /// Inspect an OpenRaft segmented WAL directory (`cluster-raft` feature required).
    Raft,
    /// Inspect an ActorWalStore root or stream directory (`cluster-actor` feature required).
    Actor,
}

#[derive(Parser)]
#[command(
    name = "hkvwal",
    about = "Read-only offline inspection and verification for HomeKV Raft and Actor WAL directories"
)]
struct Cli {
    /// Storage engine WAL format to inspect.
    #[arg(long, value_enum, default_value_t = EngineChoice::Auto, global = true)]
    engine: EngineChoice,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Inspect WAL metadata, segment inventory, record counts, and checksums without mutating disk.
    Inspect {
        /// Path to the WAL directory (Raft group dir or ActorWalStore root/stream dir).
        dir: PathBuf,
        /// Emit machine-readable JSON instead of plain text.
        #[arg(long)]
        json: bool,
    },
    /// Verify metadata inventory against segment files and distinguish torn tails from corruption.
    Verify {
        /// Path to the WAL directory (Raft group dir or ActorWalStore root/stream dir).
        dir: PathBuf,
        /// Emit machine-readable JSON instead of plain text.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ResolvedEngine {
    Raft,
    Actor,
}

fn file_starts_with_magic(path: &Path, magic: &[u8; 8]) -> bool {
    use std::io::Read;
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return false;
    };
    if !meta.file_type().is_file() {
        return false;
    }
    let Ok(mut f) = std::fs::File::open(path) else {
        return false;
    };
    let mut prefix = [0u8; 8];
    f.read_exact(&mut prefix).is_ok() && &prefix == magic
}

fn looks_like_raft_dir(dir: &Path) -> bool {
    if !dir.is_dir() {
        return false;
    }
    if file_starts_with_magic(&dir.join("meta"), b"HKVMTA01") {
        return true;
    }
    let wal_dir = dir.join("wal");
    if std::fs::symlink_metadata(&wal_dir).is_ok_and(|m| m.is_dir()) {
        if let Ok(entries) = std::fs::read_dir(&wal_dir) {
            for entry in entries.flatten() {
                if file_starts_with_magic(&entry.path(), b"HKVWAL01") {
                    return true;
                }
            }
        }
        return true;
    }
    false
}

fn looks_like_actor_dir(dir: &Path) -> bool {
    if !dir.is_dir() {
        return false;
    }
    for sub in ["shared_wal", "streams", "sst_kvs"] {
        let sub_dir = dir.join(sub);
        if std::fs::symlink_metadata(&sub_dir).is_ok_and(|m| m.is_dir()) {
            return true;
        }
    }
    for (name, magic) in [
        ("id.bin", b"HKVAID01"),
        ("meta.bin", b"HKVAMT01"),
        ("snapshot.dat", b"HKVASN01"),
        ("gc_floor.bin", b"HKVAGF01"),
        ("MANIFEST", b"HKVMNF01"),
    ] {
        if file_starts_with_magic(&dir.join(name), magic) {
            return true;
        }
    }
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if let Some(s) = name.to_str() {
                if s.starts_with("wal_")
                    && s.ends_with(".log")
                    && (file_starts_with_magic(&entry.path(), b"HKVAWL01")
                        || file_starts_with_magic(&entry.path(), b"HKVASW01"))
                {
                    return true;
                }
                if s.starts_with("sst_")
                    && s.ends_with(".sst")
                    && file_starts_with_magic(&entry.path(), b"HKVSST01")
                {
                    return true;
                }
                if s.starts_with("blob_")
                    && s.ends_with(".log")
                    && file_starts_with_magic(&entry.path(), b"HKVBLB01")
                {
                    return true;
                }
            }
        }
    }
    false
}

fn resolve_engine(choice: EngineChoice, dir: &Path) -> Result<ResolvedEngine, String> {
    match choice {
        EngineChoice::Raft => Ok(ResolvedEngine::Raft),
        EngineChoice::Actor => Ok(ResolvedEngine::Actor),
        EngineChoice::Auto => {
            if !dir.exists() {
                return Err(format!("WAL path {} does not exist", dir.display()));
            }
            let is_raft = looks_like_raft_dir(dir);
            let is_actor = looks_like_actor_dir(dir);
            match (is_raft, is_actor) {
                (true, true) => Err(format!(
                    "ambiguous WAL directory {}: matches both Raft and Actor layouts; pass --engine raft or --engine actor",
                    dir.display()
                )),
                (false, true) => Ok(ResolvedEngine::Actor),
                (true, false) => Ok(ResolvedEngine::Raft),
                (false, false) => {
                    // Legacy single-file or empty dir defaults to Raft if compiled,
                    // otherwise fails closed with an explicit engine message.
                    if cfg!(feature = "cluster-raft") {
                        Ok(ResolvedEngine::Raft)
                    } else if cfg!(feature = "cluster-actor") {
                        Err(format!(
                            "cannot auto-detect WAL engine for {}: no Actor (streams/HKVA*) or Raft (meta/wal/HKV*) markers found; pass --engine actor explicitly",
                            dir.display()
                        ))
                    } else {
                        Err(
                            "no WAL inspection engine is compiled in this build; rebuild with --features cluster-actor or --features cluster-raft"
                                .to_string(),
                        )
                    }
                }
            }
        }
    }
}

#[cfg(feature = "cluster-raft")]
mod raft_cmd {
    use std::fmt::Display;
    use std::path::Path;
    use std::process::ExitCode;

    use homekv::raft_storage::{
        inspect_wal_dir, WalInspectionReport, WalSegmentChecksumStatus, WalVerifyStatus,
    };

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

    pub fn run(dir: &Path, json: bool, verify: bool) -> ExitCode {
        let cmd_name = if verify { "verify" } else { "inspect" };
        match inspect_wal_dir(dir) {
            Ok(report) => {
                print_report(&report, json);
                if verify {
                    match report.status {
                        WalVerifyStatus::Ok | WalVerifyStatus::TornTail => ExitCode::SUCCESS,
                        WalVerifyStatus::Corrupt => ExitCode::from(2),
                    }
                } else {
                    ExitCode::SUCCESS
                }
            }
            Err(err) => {
                eprintln!("hkvwal {cmd_name} failed for {}: {err}", dir.display());
                ExitCode::from(1)
            }
        }
    }
}

#[cfg(feature = "cluster-actor")]
mod actor_cmd {
    use std::path::Path;
    use std::process::ExitCode;

    use homekv::cluster::actor::wal_inspect::{
        inspect_actor_wal_dir, ActorWalInspectionReport, ActorWalSegmentChecksumStatus,
        ActorWalVerifyStatus,
    };

    fn status_str(status: ActorWalVerifyStatus) -> &'static str {
        match status {
            ActorWalVerifyStatus::Ok => "ok",
            ActorWalVerifyStatus::TornTail => "torn_tail",
            ActorWalVerifyStatus::Corrupt => "corrupt",
        }
    }

    fn checksum_str(status: ActorWalSegmentChecksumStatus) -> &'static str {
        match status {
            ActorWalSegmentChecksumStatus::Ok => "ok",
            ActorWalSegmentChecksumStatus::TornTail => "torn_tail",
            ActorWalSegmentChecksumStatus::Corrupt => "corrupt",
        }
    }

    fn print_plain(report: &ActorWalInspectionReport) {
        println!("directory={}", report.directory);
        println!("engine={}", report.engine);
        println!("layout={}", report.layout);
        println!("status={}", status_str(report.status));
        println!("streams={}", report.streams.len());
        if !report.shared_segments.is_empty() {
            println!("shared_segments={}", report.shared_segments.len());
            for seg in &report.shared_segments {
                print!(
                    "shared_segment file={} seg={} newest={} batches={} events={} size_bytes={} valid_bytes={} trailing_bytes={} checksum={}",
                    seg.file_name,
                    seg.segment_seq,
                    seg.is_newest,
                    seg.batch_count,
                    seg.event_count,
                    seg.size_bytes,
                    seg.valid_bytes,
                    seg.trailing_bytes,
                    checksum_str(seg.checksum_status),
                );
                if let Some(detail) = &seg.detail {
                    print!(" detail={detail:?}");
                }
                println!();
            }
        }

        for stream in &report.streams {
            println!(
                "stream dir={} status={} id_valid={} entity_type={} entity_id={} recovered_head={}",
                stream.directory,
                status_str(stream.status),
                stream.identity.valid,
                stream.identity.entity_type.as_deref().unwrap_or("none"),
                stream.identity.entity_id.as_deref().unwrap_or("none"),
                stream.recovered_head_seq_no,
            );
            let m = &stream.metadata;
            print!(
                "meta exists={} valid={} size_bytes={} acked_next_seq={} active_segment={} compacted_up_to={}",
                m.exists,
                m.valid,
                m.size_bytes,
                m.acked_next_seq_no,
                m.active_segment,
                m.compacted_up_to_seq_no,
            );
            if let Some(err) = &m.error {
                print!(" error={err:?}");
            }
            println!();
            let s = &stream.snapshot;
            print!(
                "snapshot exists={} valid={} size_bytes={} next_seq={} manifest={} schema_version={}",
                s.exists,
                s.valid,
                s.size_bytes,
                s.next_seq_no
                    .map_or_else(|| "none".to_string(), |v| v.to_string()),
                s.manifest.as_deref().unwrap_or("none"),
                s.schema_version
                    .map_or_else(|| "none".to_string(), |v| v.to_string()),
            );
            if let Some(err) = &s.error {
                print!(" error={err:?}");
            }
            println!();
            if let Some(ref kvs) = stream.sst_kvs {
                println!(
                    "sst_kvs manifest_valid={} next_seq={} l0={} l1={} blob_segments={} blob_live_bytes={} blob_total_bytes={}",
                    kvs.manifest_valid,
                    kvs.manifest_next_seq_no
                        .map_or_else(|| "none".to_string(), |v| v.to_string()),
                    kvs.l0_count,
                    kvs.l1_count,
                    kvs.blob_segment_count,
                    kvs.blob_live_bytes,
                    kvs.blob_total_bytes,
                );
            }

            for seg in &stream.segments {
                let range = match (seg.first_seq, seg.next_seq) {
                    (Some(first), Some(next)) => format!("{first}..{next}"),
                    _ => "none".to_string(),
                };
                print!(
                    "segment seq={} file={} newest={} obsolete={} range={} batches={} events={} unacked={} size_bytes={} valid_bytes={} trailing_bytes={} checksum={}",
                    seg.segment_seq,
                    seg.file_name,
                    seg.is_newest,
                    seg.obsolete,
                    range,
                    seg.batch_count,
                    seg.event_count,
                    seg.unacknowledged_events,
                    seg.size_bytes,
                    seg.valid_bytes,
                    seg.trailing_bytes,
                    checksum_str(seg.checksum_status),
                );
                if let Some(detail) = &seg.detail {
                    print!(" detail={detail:?}");
                }
                println!();
            }
            for orphan in &stream.orphan_segments {
                println!("orphan_segment={orphan}");
            }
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

    fn print_report(report: &ActorWalInspectionReport, json: bool) {
        if json {
            let encoded =
                serde_json::to_string_pretty(report).expect("serialize Actor WAL report");
            println!("{encoded}");
        } else {
            print_plain(report);
        }
    }

    pub fn run(dir: &Path, json: bool, verify: bool) -> ExitCode {
        let cmd_name = if verify { "verify" } else { "inspect" };
        match inspect_actor_wal_dir(dir) {
            Ok(report) => {
                print_report(&report, json);
                if verify {
                    match report.status {
                        ActorWalVerifyStatus::Ok | ActorWalVerifyStatus::TornTail => {
                            ExitCode::SUCCESS
                        }
                        ActorWalVerifyStatus::Corrupt => ExitCode::from(2),
                    }
                } else {
                    ExitCode::SUCCESS
                }
            }
            Err(err) => {
                eprintln!("hkvwal {cmd_name} failed for {}: {err}", dir.display());
                ExitCode::from(1)
            }
        }
    }
}

fn dispatch(engine: ResolvedEngine, dir: &Path, json: bool, verify: bool) -> ExitCode {
    match engine {
        ResolvedEngine::Raft => {
            #[cfg(feature = "cluster-raft")]
            {
                raft_cmd::run(dir, json, verify)
            }
            #[cfg(not(feature = "cluster-raft"))]
            {
                let _ = (dir, json, verify);
                eprintln!(
                    "hkvwal: Raft WAL engine is not compiled in this build; rebuild with --features cluster-raft"
                );
                ExitCode::from(1)
            }
        }
        ResolvedEngine::Actor => {
            #[cfg(feature = "cluster-actor")]
            {
                actor_cmd::run(dir, json, verify)
            }
            #[cfg(not(feature = "cluster-actor"))]
            {
                let _ = (dir, json, verify);
                eprintln!(
                    "hkvwal: Actor WAL engine is not compiled in this build; rebuild with --features cluster-actor"
                );
                ExitCode::from(1)
            }
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let (dir, json, verify) = match &cli.command {
        Command::Inspect { dir, json } => (dir.as_path(), *json, false),
        Command::Verify { dir, json } => (dir.as_path(), *json, true),
    };
    let engine = match resolve_engine(cli.engine, dir) {
        Ok(engine) => engine,
        Err(err) => {
            eprintln!("hkvwal: {err}");
            return ExitCode::from(1);
        }
    };
    dispatch(engine, dir, json, verify)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_engine_detects_actor_and_raft_and_rejects_ambiguous() {
        let base = std::env::temp_dir().join(format!("hkvwal-detect-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let actor_dir = base.join("actor");
        let raft_dir = base.join("raft");
        let both_dir = base.join("both");
        std::fs::create_dir_all(actor_dir.join("streams")).unwrap();
        std::fs::create_dir_all(raft_dir.join("wal")).unwrap();
        std::fs::create_dir_all(both_dir.join("streams")).unwrap();
        std::fs::create_dir_all(both_dir.join("wal")).unwrap();

        assert_eq!(
            resolve_engine(EngineChoice::Auto, &actor_dir).unwrap(),
            ResolvedEngine::Actor
        );
        assert_eq!(
            resolve_engine(EngineChoice::Auto, &raft_dir).unwrap(),
            ResolvedEngine::Raft
        );
        assert!(resolve_engine(EngineChoice::Auto, &both_dir).is_err());
        assert_eq!(
            resolve_engine(EngineChoice::Actor, &both_dir).unwrap(),
            ResolvedEngine::Actor
        );
        assert_eq!(
            resolve_engine(EngineChoice::Raft, &both_dir).unwrap(),
            ResolvedEngine::Raft
        );

        let _ = std::fs::remove_dir_all(&base);
    }
}
