//! Zero-mutation read-only offline inspector and verifier for `cluster-actor`
//! [`ActorWalStore`](super::persistence::ActorWalStore) directories.
//!
//! Strictly opens files read-only (`File::open`) and inspects metadata via
//! `fs::symlink_metadata` without following symlinks inside the tree, deleting
//! orphan staging/segment files, truncating torn tails, or writing to disk.
//!
//! Enforces R3 recovery classification:
//! - `TornTail`: truncated header prefix (`WAL_MAGIC[..len]`) or incomplete
//!   frame body strictly at EOF of the **newest** active WAL segment, with no
//!   prior corruption, no sealed-segment truncation, no sequence gaps, and
//!   `recovered_head_seq_no >= meta.acked_next_seq_no`.
//! - `Corrupt`: torn tail in any sealed non-newest segment, truncated
//!   acknowledged prefix (`< meta.acked_next_seq_no`), bad magic, oversized
//!   header (`> 256 MiB`, rejected before allocation), XXH3-64 mismatch,
//!   sequence gap/overflow, snapshot ahead of durable WAL head, invalid UTF-8,
//!   malformed WAL filename (including uppercase hex), unexpected files/dirs,
//!   symlinks inside the tree, duplicate `PersistenceId` across slots, or
//!   corrupt `id.bin`/`meta.bin`/`snapshot.dat`.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

use serde_derive::{Deserialize, Serialize};
use tellus::PersistenceId;
use xxhash_rust::xxh3::xxh3_64;

use crate::cluster::actor::persistence::{
    decode_gc_floor_bytes, decode_shared_batch_body, parse_wal_segment_file_name,
    GC_FLOOR_FILE_NAME, GC_FLOOR_MAGIC, HEADER_LEN, ID_FILE_NAME, ID_MAGIC, MAX_FRAME_BODY_BYTES,
    META_FILE_NAME, META_MAGIC, SHARED_WAL_DIR_NAME, SHARED_WAL_MAGIC, SNAP_FILE_NAME, SNAP_MAGIC,
    SST_KVS_DIR_NAME, STREAMS_DIR_NAME, WAL_MAGIC,
};
use crate::storage::sst_kvs::{
    inspect_sst_kvs_dir_read_only, parse_blob_segment_file_name, parse_sst_table_file_name,
    SstKvsInspectReport, SstKvsVerifyStatus, BLOB_DIR_NAME, BLOB_MAGIC, MANIFEST_FILE_NAME,
    MANIFEST_MAGIC, SST_DIR_NAME, SST_MAGIC,
};

/// Overall verification status for an Actor WAL store or stream directory.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ActorWalVerifyStatus {
    Ok,
    TornTail,
    Corrupt,
}

/// Per-segment checksum and framing status reported by Actor WAL inspection.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ActorWalSegmentChecksumStatus {
    Ok,
    TornTail,
    Corrupt,
}

/// Read-only summary of a stream's `id.bin` (`HKVAID01`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActorWalIdentitySummary {
    pub exists: bool,
    pub valid: bool,
    pub entity_type: Option<String>,
    pub entity_id: Option<String>,
    pub size_bytes: u64,
    pub error: Option<String>,
}

/// Read-only summary of a stream's `meta.bin` (`HKVAMT01`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActorWalMetaSummary {
    pub exists: bool,
    pub valid: bool,
    pub size_bytes: u64,
    pub acked_next_seq_no: u64,
    pub active_segment: u64,
    pub compacted_up_to_seq_no: u64,
    pub error: Option<String>,
}

/// Read-only summary of a stream's `snapshot.dat` (`HKVASN01`).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActorWalSnapshotSummary {
    pub exists: bool,
    pub valid: bool,
    pub size_bytes: u64,
    pub next_seq_no: Option<u64>,
    pub manifest: Option<String>,
    pub schema_version: Option<u16>,
    pub error: Option<String>,
}

/// Read-only inspection report for one `wal_<seg:016x>.log` segment file.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActorWalSegmentReport {
    pub file_name: String,
    pub segment_seq: u64,
    pub is_newest: bool,
    pub obsolete: bool,
    pub first_seq: Option<u64>,
    pub next_seq: Option<u64>,
    pub batch_count: u64,
    pub event_count: u64,
    pub unacknowledged_events: u64,
    pub size_bytes: u64,
    pub valid_bytes: u64,
    pub trailing_bytes: u64,
    pub checksum_status: ActorWalSegmentChecksumStatus,
    pub detail: Option<String>,
}

/// Read-only inspection report for a single Actor WAL stream directory.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActorWalStreamReport {
    pub directory: String,
    pub status: ActorWalVerifyStatus,
    pub identity: ActorWalIdentitySummary,
    pub metadata: ActorWalMetaSummary,
    pub snapshot: ActorWalSnapshotSummary,
    #[serde(default)]
    pub sst_kvs: Option<SstKvsInspectReport>,
    pub recovered_head_seq_no: u64,
    pub segments: Vec<ActorWalSegmentReport>,
    pub orphan_segments: Vec<String>,
    pub staging_files: Vec<String>,
    pub torn_tail_candidates: Vec<String>,
    pub corruption_findings: Vec<String>,
}

/// Read-only inspection report for an `ActorWalStore` root (or single stream dir).
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ActorWalInspectionReport {
    pub directory: String,
    pub engine: String,
    #[serde(default = "default_layout_per_stream")]
    pub layout: String,
    pub status: ActorWalVerifyStatus,
    pub streams: Vec<ActorWalStreamReport>,
    #[serde(default)]
    pub shared_segments: Vec<ActorWalSegmentReport>,
    pub staging_files: Vec<String>,
    pub torn_tail_candidates: Vec<String>,
    pub corruption_findings: Vec<String>,
}

fn default_layout_per_stream() -> String {
    "per_stream".to_string()
}

/// Fast read-only magic/layout probe detecting whether `path` looks like an
/// `ActorWalStore` root, single stream directory, or standalone `sst_kvs/` dir
/// without mutating anything.
pub fn looks_like_actor_wal_dir(path: &Path) -> bool {
    if !path.is_dir() {
        return false;
    }
    for sub in [SHARED_WAL_DIR_NAME, STREAMS_DIR_NAME, SST_KVS_DIR_NAME] {
        let d = path.join(sub);
        if fs::symlink_metadata(&d).is_ok_and(|m| m.is_dir()) {
            return true;
        }
    }
    for (file_name, magic) in [
        (ID_FILE_NAME, ID_MAGIC),
        (META_FILE_NAME, META_MAGIC),
        (SNAP_FILE_NAME, SNAP_MAGIC),
        (GC_FLOOR_FILE_NAME, GC_FLOOR_MAGIC),
        (MANIFEST_FILE_NAME, MANIFEST_MAGIC),
    ] {
        let candidate = path.join(file_name);
        if file_starts_with_magic(&candidate, magic) {
            return true;
        }
    }
    if let Ok(entries) = fs::read_dir(path) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if let Some(s) = name.to_str() {
                if parse_wal_segment_file_name(s).is_some()
                    && (file_starts_with_magic(&entry.path(), WAL_MAGIC)
                        || file_starts_with_magic(&entry.path(), SHARED_WAL_MAGIC))
                {
                    return true;
                }
                if parse_sst_table_file_name(s).is_some()
                    && file_starts_with_magic(&entry.path(), SST_MAGIC)
                {
                    return true;
                }
                if parse_blob_segment_file_name(s).is_some()
                    && file_starts_with_magic(&entry.path(), BLOB_MAGIC)
                {
                    return true;
                }
            }
        }
    }
    false
}

fn file_starts_with_magic(path: &Path, magic: &[u8; 8]) -> bool {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if !meta.file_type().is_file() {
        return false;
    }
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    let mut prefix = [0u8; 8];
    file.read_exact(&mut prefix).is_ok() && &prefix == magic
}

fn is_lower_hex_byte_pair(s: &str) -> bool {
    s.len() == 2
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn read_u16(buf: &[u8], cur: &mut usize) -> Option<u16> {
    let end = cur.checked_add(2)?;
    let slice = buf.get(*cur..end)?;
    *cur = end;
    Some(u16::from_le_bytes(slice.try_into().ok()?))
}

fn read_u32(buf: &[u8], cur: &mut usize) -> Option<u32> {
    let end = cur.checked_add(4)?;
    let slice = buf.get(*cur..end)?;
    *cur = end;
    Some(u32::from_le_bytes(slice.try_into().ok()?))
}

fn read_u64(buf: &[u8], cur: &mut usize) -> Option<u64> {
    let end = cur.checked_add(8)?;
    let slice = buf.get(*cur..end)?;
    *cur = end;
    Some(u64::from_le_bytes(slice.try_into().ok()?))
}

fn read_slice<'a>(buf: &'a [u8], cur: &mut usize, len: usize) -> Option<&'a [u8]> {
    let end = cur.checked_add(len)?;
    let slice = buf.get(*cur..end)?;
    *cur = end;
    Some(slice)
}

/// Read and verify a single exact framed file using `File::open` only, checking
/// symlink safety, `file_len`, magic, and `body_len <= MAX_FRAME_BODY_BYTES`
/// before allocating the body buffer.
fn read_exact_frame_read_only(
    path: &Path,
    expected_magic: &[u8; 8],
) -> Result<(u64, Vec<u8>), (u64, String)> {
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(e) => return Err((0, format!("stat failed: {e}"))),
    };
    if meta.file_type().is_symlink() {
        return Err((0, "unexpected symlink (refusing to follow)".to_string()));
    }
    if !meta.file_type().is_file() {
        return Err((0, "expected regular file".to_string()));
    }
    let size_bytes = meta.len();
    if size_bytes < HEADER_LEN as u64 {
        return Err((size_bytes, "truncated header".to_string()));
    }
    let mut file = File::open(path).map_err(|e| (size_bytes, format!("open failed: {e}")))?;
    let mut header = [0u8; HEADER_LEN];
    file.read_exact(&mut header)
        .map_err(|e| (size_bytes, format!("read header failed: {e}")))?;
    if &header[0..8] != expected_magic {
        return Err((size_bytes, "magic mismatch".to_string()));
    }
    let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
    if body_len > MAX_FRAME_BODY_BYTES {
        return Err((
            size_bytes,
            format!("body_len {body_len} exceeds max {MAX_FRAME_BODY_BYTES}"),
        ));
    }
    let expected_total = HEADER_LEN as u64 + body_len as u64;
    if size_bytes != expected_total {
        return Err((
            size_bytes,
            format!("length mismatch: file={size_bytes} expected={expected_total}"),
        ));
    }
    let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
    let mut body = vec![0u8; body_len];
    file.read_exact(&mut body)
        .map_err(|e| (size_bytes, format!("read body failed: {e}")))?;
    if xxh3_64(&body) != expected_crc {
        return Err((size_bytes, "checksum mismatch".to_string()));
    }
    Ok((size_bytes, body))
}

fn inspect_id_file(path: &Path) -> (ActorWalIdentitySummary, Option<PersistenceId>) {
    if fs::symlink_metadata(path).is_err() {
        return (
            ActorWalIdentitySummary {
                exists: false,
                valid: false,
                entity_type: None,
                entity_id: None,
                size_bytes: 0,
                error: None,
            },
            None,
        );
    }
    let (size_bytes, body) = match read_exact_frame_read_only(path, ID_MAGIC) {
        Ok(ok) => ok,
        Err((sz, err)) => {
            return (
                ActorWalIdentitySummary {
                    exists: true,
                    valid: false,
                    entity_type: None,
                    entity_id: None,
                    size_bytes: sz,
                    error: Some(err),
                },
                None,
            );
        }
    };
    let mut cur = 0usize;
    let parsed = (|| -> Result<PersistenceId, String> {
        let t_len = read_u16(&body, &mut cur).ok_or("truncated type_len")? as usize;
        let t_bytes = read_slice(&body, &mut cur, t_len).ok_or("truncated entity_type")?;
        let e_len = read_u16(&body, &mut cur).ok_or("truncated id_len")? as usize;
        let e_bytes = read_slice(&body, &mut cur, e_len).ok_or("truncated entity_id")?;
        if cur != body.len() {
            return Err("trailing bytes in id.bin".to_string());
        }
        let entity_type =
            std::str::from_utf8(t_bytes).map_err(|e| format!("invalid utf8 type: {e}"))?;
        let entity_id =
            std::str::from_utf8(e_bytes).map_err(|e| format!("invalid utf8 id: {e}"))?;
        PersistenceId::new(entity_type, entity_id).map_err(|e| e.to_string())
    })();
    match parsed {
        Ok(id) => (
            ActorWalIdentitySummary {
                exists: true,
                valid: true,
                entity_type: Some(id.entity_type().to_owned()),
                entity_id: Some(id.entity_id().to_owned()),
                size_bytes,
                error: None,
            },
            Some(id),
        ),
        Err(err) => (
            ActorWalIdentitySummary {
                exists: true,
                valid: false,
                entity_type: None,
                entity_id: None,
                size_bytes,
                error: Some(err),
            },
            None,
        ),
    }
}

fn inspect_meta_file(path: &Path) -> ActorWalMetaSummary {
    if fs::symlink_metadata(path).is_err() {
        return ActorWalMetaSummary {
            exists: false,
            valid: false,
            size_bytes: 0,
            acked_next_seq_no: 0,
            active_segment: 0,
            compacted_up_to_seq_no: 0,
            error: None,
        };
    }
    let (size_bytes, body) = match read_exact_frame_read_only(path, META_MAGIC) {
        Ok(ok) => ok,
        Err((sz, err)) => {
            return ActorWalMetaSummary {
                exists: true,
                valid: false,
                size_bytes: sz,
                acked_next_seq_no: 0,
                active_segment: 0,
                compacted_up_to_seq_no: 0,
                error: Some(err),
            };
        }
    };
    let mut cur = 0usize;
    let parsed = (|| -> Result<(u64, u64, u64), String> {
        let acked = read_u64(&body, &mut cur).ok_or("truncated meta acked_next_seq_no")?;
        let active = read_u64(&body, &mut cur).ok_or("truncated meta active_segment")?;
        let compacted = read_u64(&body, &mut cur).ok_or("truncated meta compacted_up_to_seq_no")?;
        if cur != body.len() {
            return Err("trailing bytes in meta.bin".to_string());
        }
        if compacted > acked {
            return Err(format!(
                "meta.bin compacted_up_to ({compacted}) exceeds acked_next_seq_no ({acked})"
            ));
        }
        Ok((acked, active, compacted))
    })();
    match parsed {
        Ok((acked_next_seq_no, active_segment, compacted_up_to_seq_no)) => ActorWalMetaSummary {
            exists: true,
            valid: true,
            size_bytes,
            acked_next_seq_no,
            active_segment,
            compacted_up_to_seq_no,
            error: None,
        },
        Err(err) => ActorWalMetaSummary {
            exists: true,
            valid: false,
            size_bytes,
            acked_next_seq_no: 0,
            active_segment: 0,
            compacted_up_to_seq_no: 0,
            error: Some(err),
        },
    }
}

fn inspect_snapshot_file(path: &Path) -> ActorWalSnapshotSummary {
    if fs::symlink_metadata(path).is_err() {
        return ActorWalSnapshotSummary {
            exists: false,
            valid: false,
            size_bytes: 0,
            next_seq_no: None,
            manifest: None,
            schema_version: None,
            error: None,
        };
    }
    let (size_bytes, body) = match read_exact_frame_read_only(path, SNAP_MAGIC) {
        Ok(ok) => ok,
        Err((sz, err)) => {
            return ActorWalSnapshotSummary {
                exists: true,
                valid: false,
                size_bytes: sz,
                next_seq_no: None,
                manifest: None,
                schema_version: None,
                error: Some(err),
            };
        }
    };
    let mut cur = 0usize;
    let parsed = (|| -> Result<(u64, u16, String), String> {
        let next_seq = read_u64(&body, &mut cur).ok_or("truncated next_seq_no")?;
        let ver = read_u16(&body, &mut cur).ok_or("truncated schema_version")?;
        let m_len = read_u32(&body, &mut cur).ok_or("truncated manifest_len")? as usize;
        let m_bytes = read_slice(&body, &mut cur, m_len).ok_or("truncated manifest")?;
        if m_bytes.contains(&0) {
            return Err("manifest contains NUL byte".to_string());
        }
        let manifest = std::str::from_utf8(m_bytes)
            .map_err(|e| format!("invalid utf8 manifest: {e}"))?
            .to_owned();
        let p_len = read_u32(&body, &mut cur).ok_or("truncated payload_len")? as usize;
        let _payload = read_slice(&body, &mut cur, p_len).ok_or("truncated payload")?;
        if cur != body.len() {
            return Err("trailing bytes in snapshot.dat".to_string());
        }
        Ok((next_seq, ver, manifest))
    })();
    match parsed {
        Ok((next_seq, ver, manifest)) => ActorWalSnapshotSummary {
            exists: true,
            valid: true,
            size_bytes,
            next_seq_no: Some(next_seq),
            manifest: Some(manifest),
            schema_version: Some(ver),
            error: None,
        },
        Err(err) => ActorWalSnapshotSummary {
            exists: true,
            valid: false,
            size_bytes,
            next_seq_no: None,
            manifest: None,
            schema_version: None,
            error: Some(err),
        },
    }
}

fn validate_wal_batch_body(body: &[u8]) -> Result<(u64, u32), String> {
    let mut cur = 0usize;
    let start_seq = read_u64(body, &mut cur).ok_or("truncated start_seq_no")?;
    let count = read_u32(body, &mut cur).ok_or("truncated event_count")?;
    if count == 0 {
        return Err("zero-event WAL batch frame".to_string());
    }
    for _ in 0..count {
        let _ver = read_u16(body, &mut cur).ok_or("truncated schema_version")?;
        let m_len = read_u32(body, &mut cur).ok_or("truncated manifest_len")? as usize;
        let m_bytes = read_slice(body, &mut cur, m_len).ok_or("truncated manifest")?;
        if m_bytes.contains(&0) {
            return Err("manifest contains NUL byte".to_string());
        }
        std::str::from_utf8(m_bytes).map_err(|e| format!("invalid utf8 manifest: {e}"))?;
        let p_len = read_u32(body, &mut cur).ok_or("truncated payload_len")? as usize;
        let _payload = read_slice(body, &mut cur, p_len).ok_or("truncated payload")?;
    }
    if cur != body.len() {
        return Err("trailing bytes in WAL batch frame".to_string());
    }
    Ok((start_seq, count))
}

fn inspect_wal_segment_read_only(
    file_name: String,
    segment_seq: u64,
    wal_path: &Path,
    is_newest: bool,
    acked_next_seq_no: u64,
) -> ActorWalSegmentReport {
    let meta = match fs::symlink_metadata(wal_path) {
        Ok(m) => m,
        Err(e) => {
            return ActorWalSegmentReport {
                file_name,
                segment_seq,
                is_newest,
                obsolete: false,
                first_seq: None,
                next_seq: None,
                batch_count: 0,
                event_count: 0,
                unacknowledged_events: 0,
                size_bytes: 0,
                valid_bytes: 0,
                trailing_bytes: 0,
                checksum_status: ActorWalSegmentChecksumStatus::Corrupt,
                detail: Some(format!("stat failed: {e}")),
            };
        }
    };
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return ActorWalSegmentReport {
            file_name,
            segment_seq,
            is_newest,
            obsolete: false,
            first_seq: None,
            next_seq: None,
            batch_count: 0,
            event_count: 0,
            unacknowledged_events: 0,
            size_bytes: meta.len(),
            valid_bytes: 0,
            trailing_bytes: meta.len(),
            checksum_status: ActorWalSegmentChecksumStatus::Corrupt,
            detail: Some("WAL segment is symlink or non-regular file".to_string()),
        };
    }

    let total_len = meta.len();
    let mut file = match File::open(wal_path) {
        Ok(f) => f,
        Err(e) => {
            return ActorWalSegmentReport {
                file_name,
                segment_seq,
                is_newest,
                obsolete: false,
                first_seq: None,
                next_seq: None,
                batch_count: 0,
                event_count: 0,
                unacknowledged_events: 0,
                size_bytes: total_len,
                valid_bytes: 0,
                trailing_bytes: total_len,
                checksum_status: ActorWalSegmentChecksumStatus::Corrupt,
                detail: Some(format!("open failed: {e}")),
            };
        }
    };

    let mut offset = 0u64;
    let mut first_seq: Option<u64> = None;
    let mut expected_next: Option<u64> = None;
    let mut batch_count = 0u64;
    let mut event_count = 0u64;
    let mut unacknowledged_events = 0u64;
    let mut checksum_status = ActorWalSegmentChecksumStatus::Ok;
    let mut detail: Option<String> = None;

    while offset < total_len {
        let remaining = total_len - offset;
        if remaining < HEADER_LEN as u64 {
            let mut prefix = vec![0u8; remaining as usize];
            if file.seek(SeekFrom::Start(offset)).is_err() || file.read_exact(&mut prefix).is_err()
            {
                checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
                detail = Some(format!("read trailing header failed at offset {offset}"));
                break;
            }
            let magic_prefix_len = prefix.len().min(WAL_MAGIC.len());
            if is_newest && prefix[..magic_prefix_len] == WAL_MAGIC[..magic_prefix_len] {
                checksum_status = ActorWalSegmentChecksumStatus::TornTail;
                detail = Some(format!(
                    "truncated frame header ({remaining} bytes) at EOF of newest segment offset {offset}"
                ));
            } else {
                checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
                detail = Some(format!(
                    "corrupt trailing header (is_newest={is_newest}) at offset {offset}"
                ));
            }
            break;
        }

        let mut header = [0u8; HEADER_LEN];
        if file.seek(SeekFrom::Start(offset)).is_err() || file.read_exact(&mut header).is_err() {
            checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
            detail = Some(format!("read header failed at offset {offset}"));
            break;
        }
        if &header[0..8] != WAL_MAGIC {
            checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
            detail = Some(format!("bad WAL magic at offset {offset}"));
            break;
        }
        let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        if body_len > MAX_FRAME_BODY_BYTES {
            checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
            detail = Some(format!(
                "oversized WAL frame ({body_len}) at offset {offset} exceeds max {MAX_FRAME_BODY_BYTES}"
            ));
            break;
        }
        let frame_total = HEADER_LEN as u64 + body_len as u64;
        if remaining < frame_total {
            if is_newest {
                checksum_status = ActorWalSegmentChecksumStatus::TornTail;
                detail = Some(format!(
                    "truncated frame body ({remaining}/{frame_total} bytes) at EOF of newest segment offset {offset}"
                ));
            } else {
                checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
                detail = Some(format!(
                    "truncated frame in sealed WAL segment at offset {offset}"
                ));
            }
            break;
        }

        let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
        let mut body = vec![0u8; body_len];
        if file.read_exact(&mut body).is_err() {
            checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
            detail = Some(format!("read body failed at offset {offset}"));
            break;
        }
        if xxh3_64(&body) != expected_crc {
            checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
            detail = Some(format!("WAL checksum mismatch at offset {offset}"));
            break;
        }
        let (start_seq, count_u32) = match validate_wal_batch_body(&body) {
            Ok(ok) => ok,
            Err(err) => {
                checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
                detail = Some(format!("invalid WAL batch at offset {offset}: {err}"));
                break;
            }
        };
        if let Some(exp) = expected_next {
            if start_seq != exp {
                checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
                detail = Some(format!(
                    "sequence gap in segment at offset {offset}: expected {exp}, got {start_seq}"
                ));
                break;
            }
        } else {
            first_seq = Some(start_seq);
        }
        let Some(next) = start_seq.checked_add(u64::from(count_u32)) else {
            checksum_status = ActorWalSegmentChecksumStatus::Corrupt;
            detail = Some(format!("sequence overflow at offset {offset}"));
            break;
        };
        if next > acked_next_seq_no {
            let unacked_start = start_seq.max(acked_next_seq_no);
            unacknowledged_events =
                unacknowledged_events.saturating_add(next.saturating_sub(unacked_start));
        }
        batch_count = batch_count.saturating_add(1);
        event_count = event_count.saturating_add(u64::from(count_u32));
        expected_next = Some(next);
        offset += frame_total;
    }

    ActorWalSegmentReport {
        file_name,
        segment_seq,
        is_newest,
        obsolete: false,
        first_seq,
        next_seq: expected_next,
        batch_count,
        event_count,
        unacknowledged_events,
        size_bytes: total_len,
        valid_bytes: offset,
        trailing_bytes: total_len.saturating_sub(offset),
        checksum_status,
        detail,
    }
}

fn inspect_actor_stream_dir_inner(
    slot_dir: &Path,
) -> io::Result<(ActorWalStreamReport, Option<PersistenceId>, bool)> {
    let directory = slot_dir.display().to_string();
    let mut staging_files = Vec::new();
    let mut orphan_segments = Vec::new();
    let mut torn_tail_candidates = Vec::new();
    let mut corruption_findings = Vec::new();
    let mut wal_files: Vec<(u64, String, std::path::PathBuf)> = Vec::new();
    let mut has_any_state_marker = false;
    let mut has_sst_kvs = false;

    for item in fs::read_dir(slot_dir)? {
        let item = item?;
        let path = item.path();
        let entry_meta = fs::symlink_metadata(&path)?;
        let raw_name = item.file_name();
        let Some(name) = raw_name.to_str() else {
            corruption_findings.push(format!(
                "non-UTF-8 entry '{}' in {}",
                raw_name.to_string_lossy(),
                directory
            ));
            continue;
        };
        if entry_meta.file_type().is_symlink() {
            corruption_findings.push(format!(
                "unexpected symlink '{name}' in {directory} (refusing to follow)"
            ));
            continue;
        }
        if entry_meta.file_type().is_dir() {
            if name == SST_KVS_DIR_NAME {
                has_any_state_marker = true;
                has_sst_kvs = true;
                continue;
            }
            corruption_findings.push(format!("unexpected subdirectory '{name}' in {directory}"));
            continue;
        }
        if !entry_meta.file_type().is_file() {
            corruption_findings.push(format!("unexpected non-regular entry '{name}' in {directory}"));
            continue;
        }

        if name.ends_with(".tmp") {
            staging_files.push(name.to_string());
            continue;
        }
        if name == ID_FILE_NAME || name == META_FILE_NAME || name == SNAP_FILE_NAME {
            has_any_state_marker = true;
            continue;
        }
        if name.starts_with("wal_") || name.ends_with(".log") {
            has_any_state_marker = true;
            match parse_wal_segment_file_name(name) {
                Some(seg_seq) => wal_files.push((seg_seq, name.to_string(), path)),
                None => {
                    corruption_findings.push(format!(
                        "malformed WAL segment filename '{name}' in {directory}"
                    ));
                }
            }
            continue;
        }
        corruption_findings.push(format!("unexpected file '{name}' in {directory}"));
    }
    staging_files.sort();
    wal_files.sort_by_key(|(seg_seq, _, _)| *seg_seq);

    let (identity, parsed_id) = inspect_id_file(&slot_dir.join(ID_FILE_NAME));
    let metadata = inspect_meta_file(&slot_dir.join(META_FILE_NAME));
    let snapshot = inspect_snapshot_file(&slot_dir.join(SNAP_FILE_NAME));
    if snapshot.exists && has_sst_kvs {
        corruption_findings.push(format!(
            "mixed snapshot.dat and sst_kvs/ in {directory}"
        ));
    }
    let sst_kvs = if has_sst_kvs {
        let rep = inspect_sst_kvs_dir_read_only(&slot_dir.join(SST_KVS_DIR_NAME))?;
        for s in &rep.staging_files {
            staging_files.push(format!("{SST_KVS_DIR_NAME}/{s}"));
        }
        for t in &rep.torn_tail_candidates {
            torn_tail_candidates.push(format!("{directory}:{SST_KVS_DIR_NAME}/{t}"));
        }
        for c in &rep.corruption_findings {
            corruption_findings.push(format!("{SST_KVS_DIR_NAME}: {c}"));
        }
        staging_files.sort();
        Some(rep)
    } else {
        None
    };

    if !has_any_state_marker && corruption_findings.is_empty() {
        return Ok((
            ActorWalStreamReport {
                directory,
                status: ActorWalVerifyStatus::Ok,
                identity,
                metadata,
                snapshot,
                sst_kvs,
                recovered_head_seq_no: 0,
                segments: Vec::new(),
                orphan_segments,
                staging_files,
                torn_tail_candidates,
                corruption_findings,
            },
            None,
            true,
        ));
    }

    if !identity.exists {
        corruption_findings.push(format!("stream directory {directory} has state without id.bin"));
    } else if !identity.valid {
        corruption_findings.push(format!(
            "corrupt id.bin in {directory}: {}",
            identity.error.as_deref().unwrap_or("unknown error")
        ));
    }

    if metadata.exists && !metadata.valid {
        corruption_findings.push(format!(
            "corrupt meta.bin in {directory}: {}",
            metadata.error.as_deref().unwrap_or("unknown error")
        ));
    }
    if snapshot.exists && !snapshot.valid {
        corruption_findings.push(format!(
            "corrupt snapshot.dat in {directory}: {}",
            snapshot.error.as_deref().unwrap_or("unknown error")
        ));
    }

    let meta_active = if metadata.valid {
        metadata.active_segment
    } else {
        0
    };
    let meta_acked = if metadata.valid {
        metadata.acked_next_seq_no
    } else {
        0
    };
    let meta_compacted = if metadata.valid {
        metadata.compacted_up_to_seq_no
    } else {
        0
    };

    let wal_count = wal_files.len();
    let mut segments = Vec::with_capacity(wal_count);
    let mut expected_next: Option<u64> = None;
    for (idx, (seg_seq, file_name, path)) in wal_files.into_iter().enumerate() {
        let is_newest = idx + 1 == wal_count && seg_seq >= meta_active;
        let mut rep =
            inspect_wal_segment_read_only(file_name, seg_seq, &path, is_newest, meta_acked);
        match rep.checksum_status {
            ActorWalSegmentChecksumStatus::Ok => {}
            ActorWalSegmentChecksumStatus::TornTail => {
                torn_tail_candidates.push(format!(
                    "{}:{} (valid_bytes={}, trailing_bytes={})",
                    directory, rep.file_name, rep.valid_bytes, rep.trailing_bytes
                ));
            }
            ActorWalSegmentChecksumStatus::Corrupt => {
                corruption_findings.push(format!(
                    "corrupt WAL segment {} in {}: {}",
                    rep.file_name,
                    directory,
                    rep.detail.as_deref().unwrap_or("corrupt")
                ));
            }
        }
        if let (Some(seg_start), Some(seg_next)) = (rep.first_seq, rep.next_seq) {
            if metadata.valid {
                if expected_next.is_none() && seg_next <= meta_compacted {
                    rep.obsolete = true;
                    orphan_segments.push(rep.file_name.clone());
                } else if let Some(exp) = expected_next {
                    if seg_start != exp {
                        corruption_findings.push(format!(
                            "sequence gap across segments at {} in {}: expected {exp}, got {seg_start}",
                            rep.file_name, directory
                        ));
                    }
                    expected_next = Some(seg_next);
                } else {
                    if seg_start != meta_compacted {
                        corruption_findings.push(format!(
                            "missing WAL prefix at {} in {}: expected start seq {meta_compacted}, got {seg_start}",
                            rep.file_name, directory
                        ));
                    }
                    expected_next = Some(seg_next);
                }
            } else {
                if let Some(exp) = expected_next {
                    if seg_start != exp {
                        corruption_findings.push(format!(
                            "sequence gap across segments at {} in {}: expected {exp}, got {seg_start}",
                            rep.file_name, directory
                        ));
                    }
                }
                expected_next = Some(seg_next);
            }
        }
        segments.push(rep);
    }

    let recovered_head = expected_next.unwrap_or(meta_compacted);
    if metadata.valid && recovered_head < meta_acked {
        corruption_findings.push(format!(
            "acknowledged WAL prefix truncated in {directory}: recovered {recovered_head} < acked {meta_acked}"
        ));
    }

    if snapshot.valid && (metadata.exists || !segments.is_empty()) {
        if let Some(snap_next) = snapshot.next_seq_no {
            if snap_next > recovered_head {
                corruption_findings.push(format!(
                    "snapshot next_seq_no ({snap_next}) exceeds durable WAL head ({recovered_head}) in {directory}"
                ));
            }
        }
    }
    if let Some(ref kvs_rep) = sst_kvs {
        if kvs_rep.manifest_valid && (metadata.exists || !segments.is_empty()) {
            if let Some(m_next) = kvs_rep.manifest_next_seq_no {
                if m_next > recovered_head {
                    corruption_findings.push(format!(
                        "sst_kvs MANIFEST next_seq_no ({m_next}) exceeds durable WAL head ({recovered_head}) in {directory}"
                    ));
                }
            }
        }
    }

    let status = if !corruption_findings.is_empty() {
        ActorWalVerifyStatus::Corrupt
    } else if !torn_tail_candidates.is_empty() {
        ActorWalVerifyStatus::TornTail
    } else {
        ActorWalVerifyStatus::Ok
    };

    Ok((
        ActorWalStreamReport {
            directory,
            status,
            identity,
            metadata,
            snapshot,
            sst_kvs,
            recovered_head_seq_no: recovered_head,
            segments,
            orphan_segments,
            staging_files,
            torn_tail_candidates,
            corruption_findings,
        },
        parsed_id,
        false,
    ))
}

/// Inspect a single Actor WAL stream directory (`id.bin` / `meta.bin` /
/// `snapshot.dat` / `wal_*.log` / `sst_kvs/`) strictly read-only.
pub fn inspect_actor_stream_dir(path: impl AsRef<Path>) -> io::Result<ActorWalStreamReport> {
    let dir = path.as_ref();
    if !dir.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("Actor WAL stream directory {} does not exist", dir.display()),
        ));
    }
    if !dir.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("Actor WAL stream path {} is not a directory", dir.display()),
        ));
    }
    let (report, _, _) = inspect_actor_stream_dir_inner(dir)?;
    Ok(report)
}

/// Inspect either an `ActorWalStore` root directory (`streams/<bucket>/<slot>/`),
/// a single stream directory, or a standalone `sst_kvs/` directory strictly read-only.
pub fn inspect_actor_wal_dir(path: impl AsRef<Path>) -> io::Result<ActorWalInspectionReport> {
    let dir = path.as_ref();
    if !dir.exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("Actor WAL directory {} does not exist", dir.display()),
        ));
    }
    let directory = dir.display().to_string();
    if !dir.is_dir() {
        return Ok(ActorWalInspectionReport {
            directory,
            engine: "actor".to_string(),
            layout: "unknown".to_string(),
            status: ActorWalVerifyStatus::Corrupt,
            streams: Vec::new(),
            shared_segments: Vec::new(),
            staging_files: Vec::new(),
            torn_tail_candidates: Vec::new(),
            corruption_findings: vec!["Actor WAL path is not a directory".to_string()],
        });
    }

    let shared_dir = dir.join(SHARED_WAL_DIR_NAME);
    let shared_meta = fs::symlink_metadata(&shared_dir).ok();
    let streams_root = dir.join(STREAMS_DIR_NAME);
    let streams_root_meta = fs::symlink_metadata(&streams_root).ok();

    if let Some(ref smeta) = shared_meta {
        if smeta.file_type().is_symlink() {
            return Ok(ActorWalInspectionReport {
                directory,
                engine: "actor".to_string(),
                layout: "shared_log".to_string(),
                status: ActorWalVerifyStatus::Corrupt,
                streams: Vec::new(),
                shared_segments: Vec::new(),
                staging_files: Vec::new(),
                torn_tail_candidates: Vec::new(),
                corruption_findings: vec![
                    "shared_wal entry is a symlink (refusing to follow)".to_string(),
                ],
            });
        }
        if !smeta.file_type().is_dir() {
            return Ok(ActorWalInspectionReport {
                directory,
                engine: "actor".to_string(),
                layout: "shared_log".to_string(),
                status: ActorWalVerifyStatus::Corrupt,
                streams: Vec::new(),
                shared_segments: Vec::new(),
                staging_files: Vec::new(),
                torn_tail_candidates: Vec::new(),
                corruption_findings: vec![
                    "shared_wal entry is not a directory".to_string(),
                ],
            });
        }
        return inspect_shared_wal_root(dir, &shared_dir, streams_root_meta.as_ref().map(|_| streams_root.as_path()));
    }

    if let Some(meta) = streams_root_meta {
        if meta.file_type().is_symlink() {
            return Ok(ActorWalInspectionReport {
                directory,
                engine: "actor".to_string(),
                layout: "per_stream".to_string(),
                status: ActorWalVerifyStatus::Corrupt,
                streams: Vec::new(),
                shared_segments: Vec::new(),
                staging_files: Vec::new(),
                torn_tail_candidates: Vec::new(),
                corruption_findings: vec![
                    "streams entry is a symlink (refusing to follow)".to_string(),
                ],
            });
        }
        if meta.file_type().is_dir() {
            return inspect_store_root(dir, &streams_root);
        }
    }

    // Standalone direct sst_kvs/ directory (contains MANIFEST, sst/, or blobs/ without id.bin).
    let is_standalone_sst = !dir.join(ID_FILE_NAME).exists()
        && (dir.join(MANIFEST_FILE_NAME).exists()
            || dir.join(SST_DIR_NAME).exists()
            || dir.join(BLOB_DIR_NAME).exists());
    if is_standalone_sst {
        let rep = inspect_sst_kvs_dir_read_only(dir)?;
        let status = match rep.status {
            SstKvsVerifyStatus::Ok => ActorWalVerifyStatus::Ok,
            SstKvsVerifyStatus::TornTail => ActorWalVerifyStatus::TornTail,
            SstKvsVerifyStatus::Corrupt => ActorWalVerifyStatus::Corrupt,
        };
        let staging_files = rep.staging_files.clone();
        let torn_tail_candidates = rep.torn_tail_candidates.clone();
        let corruption_findings = rep.corruption_findings.clone();
        let stream_report = ActorWalStreamReport {
            directory: directory.clone(),
            status,
            identity: ActorWalIdentitySummary {
                exists: false,
                valid: false,
                entity_type: None,
                entity_id: None,
                size_bytes: 0,
                error: None,
            },
            metadata: ActorWalMetaSummary {
                exists: false,
                valid: true,
                size_bytes: 0,
                acked_next_seq_no: 0,
                active_segment: 0,
                compacted_up_to_seq_no: 0,
                error: None,
            },
            snapshot: ActorWalSnapshotSummary {
                exists: false,
                valid: true,
                size_bytes: 0,
                next_seq_no: rep.manifest_next_seq_no,
                manifest: None,
                schema_version: None,
                error: None,
            },
            sst_kvs: Some(rep),
            recovered_head_seq_no: 0,
            segments: Vec::new(),
            orphan_segments: Vec::new(),
            staging_files: staging_files.clone(),
            torn_tail_candidates: torn_tail_candidates.clone(),
            corruption_findings: corruption_findings.clone(),
        };
        return Ok(ActorWalInspectionReport {
            directory,
            engine: "actor".to_string(),
            layout: "sst_kvs".to_string(),
            status,
            streams: vec![stream_report],
            shared_segments: Vec::new(),
            staging_files,
            torn_tail_candidates,
            corruption_findings,
        });
    }

    // Single stream directory layout.
    let (stream_report, _, _) = inspect_actor_stream_dir_inner(dir)?;
    let status = stream_report.status;
    let staging_files = stream_report
        .staging_files
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    let torn_tail_candidates = stream_report.torn_tail_candidates.clone();
    let corruption_findings = stream_report.corruption_findings.clone();
    Ok(ActorWalInspectionReport {
        directory,
        engine: "actor".to_string(),
        layout: "per_stream".to_string(),
        status,
        streams: vec![stream_report],
        shared_segments: Vec::new(),
        staging_files,
        torn_tail_candidates,
        corruption_findings,
    })
}

fn inspect_store_root(root_dir: &Path, streams_root: &Path) -> io::Result<ActorWalInspectionReport> {
    let directory = root_dir.display().to_string();
    let mut streams = Vec::new();
    let mut staging_files = Vec::new();
    let mut torn_tail_candidates = Vec::new();
    let mut corruption_findings = Vec::new();
    let mut seen_ids: BTreeSet<(String, String)> = BTreeSet::new();

    for root_item in fs::read_dir(root_dir)? {
        let root_item = root_item?;
        let raw_name = root_item.file_name();
        let Some(name) = raw_name.to_str() else {
            corruption_findings.push(format!(
                "non-UTF-8 entry '{}' in {directory}",
                raw_name.to_string_lossy()
            ));
            continue;
        };
        if name == STREAMS_DIR_NAME {
            continue;
        }
        if name.ends_with(".tmp") {
            staging_files.push(name.to_string());
            continue;
        }
    }

    let mut bucket_paths = Vec::new();
    for bucket_entry in fs::read_dir(streams_root)? {
        let bucket_entry = bucket_entry?;
        let bucket_path = bucket_entry.path();
        let bmeta = fs::symlink_metadata(&bucket_path)?;
        let raw_name = bucket_entry.file_name();
        let Some(bname) = raw_name.to_str() else {
            corruption_findings.push(format!(
                "non-UTF-8 bucket entry '{}' in {}",
                raw_name.to_string_lossy(),
                streams_root.display()
            ));
            continue;
        };
        if bmeta.file_type().is_symlink() {
            corruption_findings.push(format!(
                "unexpected symlink bucket '{bname}' in {}",
                streams_root.display()
            ));
            continue;
        }
        if !bmeta.file_type().is_dir() {
            if bname.ends_with(".tmp") {
                staging_files.push(format!("{STREAMS_DIR_NAME}/{bname}"));
            } else {
                corruption_findings.push(format!(
                    "unexpected non-directory entry '{bname}' in {}",
                    streams_root.display()
                ));
            }
            continue;
        }
        if !is_lower_hex_byte_pair(bname) {
            corruption_findings.push(format!(
                "unexpected bucket directory name '{bname}' in {}",
                streams_root.display()
            ));
            continue;
        }
        bucket_paths.push((bname.to_string(), bucket_path));
    }
    bucket_paths.sort_by(|a, b| a.0.cmp(&b.0));

    for (bname, bucket_path) in bucket_paths {
        let mut slot_paths = Vec::new();
        for slot_entry in fs::read_dir(&bucket_path)? {
            let slot_entry = slot_entry?;
            let slot_path = slot_entry.path();
            let smeta = fs::symlink_metadata(&slot_path)?;
            let raw_name = slot_entry.file_name();
            let Some(sname) = raw_name.to_str() else {
                corruption_findings.push(format!(
                    "non-UTF-8 slot entry '{}' in {}",
                    raw_name.to_string_lossy(),
                    bucket_path.display()
                ));
                continue;
            };
            if smeta.file_type().is_symlink() {
                corruption_findings.push(format!(
                    "unexpected symlink slot '{sname}' in {}",
                    bucket_path.display()
                ));
                continue;
            }
            if !smeta.file_type().is_dir() {
                if sname.ends_with(".tmp") {
                    staging_files.push(format!("{STREAMS_DIR_NAME}/{bname}/{sname}"));
                } else {
                    corruption_findings.push(format!(
                        "unexpected non-directory entry '{sname}' in {}",
                        bucket_path.display()
                    ));
                }
                continue;
            }
            slot_paths.push((sname.to_string(), slot_path));
        }
        slot_paths.sort_by(|a, b| a.0.cmp(&b.0));

        for (sname, slot_path) in slot_paths {
            let (stream_report, parsed_id, is_empty_benign) =
                inspect_actor_stream_dir_inner(&slot_path)?;
            for tmp in &stream_report.staging_files {
                staging_files.push(format!("{STREAMS_DIR_NAME}/{bname}/{sname}/{tmp}"));
            }
            if is_empty_benign {
                continue;
            }
            if let Some(id) = parsed_id {
                let key = (id.entity_type().to_owned(), id.entity_id().to_owned());
                if !seen_ids.insert(key) {
                    corruption_findings.push(format!(
                        "duplicate stream directory for {id} at {}",
                        slot_path.display()
                    ));
                }
            }
            torn_tail_candidates.extend(stream_report.torn_tail_candidates.iter().cloned());
            corruption_findings.extend(stream_report.corruption_findings.iter().cloned());
            streams.push(stream_report);
        }
    }

    staging_files.sort();
    let status = if !corruption_findings.is_empty() {
        ActorWalVerifyStatus::Corrupt
    } else if !torn_tail_candidates.is_empty() {
        ActorWalVerifyStatus::TornTail
    } else {
        ActorWalVerifyStatus::Ok
    };

    Ok(ActorWalInspectionReport {
        directory,
        engine: "actor".to_string(),
        layout: "per_stream".to_string(),
        status,
        streams,
        shared_segments: Vec::new(),
        staging_files,
        torn_tail_candidates,
        corruption_findings,
    })
}


fn inspect_shared_wal_root(
    root_dir: &Path,
    shared_dir: &Path,
    streams_root_opt: Option<&Path>,
) -> io::Result<ActorWalInspectionReport> {
    let directory = root_dir.display().to_string();
    let mut streams: Vec<ActorWalStreamReport> = Vec::new();
    let mut shared_segments: Vec<ActorWalSegmentReport> = Vec::new();
    let mut staging_files: Vec<String> = Vec::new();
    let mut torn_tail_candidates: Vec<String> = Vec::new();
    let mut corruption_findings: Vec<String> = Vec::new();

    // 1. Check root entries for non-UTF-8 / unexpected symlinks.
    for root_item in fs::read_dir(root_dir)? {
        let root_item = root_item?;
        let rpath = root_item.path();
        let raw_name = root_item.file_name();
        let Some(name) = raw_name.to_str() else {
            corruption_findings.push(format!(
                "non-UTF-8 entry '{}' in {directory}",
                raw_name.to_string_lossy()
            ));
            continue;
        };
        if name == SHARED_WAL_DIR_NAME || name == STREAMS_DIR_NAME {
            continue;
        }
        let rmeta = fs::symlink_metadata(&rpath)?;
        if rmeta.file_type().is_symlink() {
            corruption_findings.push(format!("unexpected symlink '{name}' in {directory}"));
        } else if name.ends_with(".tmp") {
            staging_files.push(name.to_string());
        } else {
            corruption_findings.push(format!("unexpected entry '{name}' in {directory}"));
        }
    }

    // 2. Scan shared_wal/ strictly read-only via symlink_metadata.
    let mut wal_files: Vec<(u64, String, std::path::PathBuf)> = Vec::new();
    let mut gc_floor_path: Option<std::path::PathBuf> = None;
    for item in fs::read_dir(shared_dir)? {
        let item = item?;
        let path = item.path();
        let meta = fs::symlink_metadata(&path)?;
        let raw_name = item.file_name();
        let Some(name) = raw_name.to_str() else {
            corruption_findings.push(format!(
                "non-UTF-8 entry '{}' in {}",
                raw_name.to_string_lossy(),
                shared_dir.display()
            ));
            continue;
        };
        if meta.file_type().is_symlink() {
            corruption_findings.push(format!(
                "unexpected symlink '{name}' in {}",
                shared_dir.display()
            ));
            continue;
        }
        if !meta.file_type().is_file() {
            corruption_findings.push(format!(
                "unexpected non-file '{name}' in {}",
                shared_dir.display()
            ));
            continue;
        }
        if name == GC_FLOOR_FILE_NAME {
            gc_floor_path = Some(path);
            continue;
        }
        if name == format!("{GC_FLOOR_FILE_NAME}.tmp") {
            staging_files.push(format!("{SHARED_WAL_DIR_NAME}/{name}"));
            continue;
        }
        if let Some(seg) = parse_wal_segment_file_name(name) {
            wal_files.push((seg, name.to_string(), path));
        } else {
            corruption_findings.push(format!(
                "unexpected or malformed file '{name}' in {}",
                shared_dir.display()
            ));
        }
    }
    wal_files.sort_by_key(|(seg, _, _)| *seg);

    // 3. Parse optional gc_floor.bin read-only.
    let mut min_retained_segment = 0u64;
    let mut stream_floors: BTreeMap<(String, String), u64> = BTreeMap::new();
    if let Some(fp) = gc_floor_path {
        match fs::read(&fp) {
            Ok(bytes) => match decode_gc_floor_bytes(&bytes) {
                Ok((min_seg, floors)) => {
                    min_retained_segment = min_seg;
                    stream_floors = floors;
                }
                Err(e) => corruption_findings.push(format!("corrupt gc_floor.bin: {e}")),
            },
            Err(e) => corruption_findings.push(format!("cannot read gc_floor.bin: {e}")),
        }
    }

    // 4. Verify segment contiguity.
    if let Some((first_seg, _, _)) = wal_files.first() {
        if *first_seg != min_retained_segment {
            corruption_findings.push(format!(
                "shared WAL segment gap at start: expected {min_retained_segment}, found {first_seg}"
            ));
        }
        for window in wal_files.windows(2) {
            if window[0].0.checked_add(1) != Some(window[1].0) {
                corruption_findings.push(format!(
                    "shared WAL segment gap between {} and {}",
                    window[0].0, window[1].0
                ));
            }
        }
    }

    // 5. Inspect shared WAL segments read-only.
    let mut slot_to_id: HashMap<u32, (String, String)> = HashMap::new();
    let mut id_to_slot: HashMap<(String, String), u32> = HashMap::new();
    let mut stream_heads: BTreeMap<(String, String), u64> = stream_floors.clone();

    for (idx, (seg_seq, fname, seg_path)) in wal_files.iter().enumerate() {
        let is_newest = idx + 1 == wal_files.len();
        let mut file = File::open(seg_path)?;
        let size_bytes = file.metadata()?.len();
        let mut offset = 0u64;
        let mut batch_count = 0u64;
        let mut event_count = 0u64;
        let mut first_seq: Option<u64> = None;
        let mut last_next: Option<u64> = None;
        let mut seg_status = ActorWalSegmentChecksumStatus::Ok;
        let mut detail: Option<String> = None;

        while offset < size_bytes {
            let remaining = size_bytes - offset;
            if remaining < HEADER_LEN as u64 {
                let mut prefix = vec![0u8; remaining as usize];
                file.seek(SeekFrom::Start(offset))?;
                file.read_exact(&mut prefix)?;
                let mlen = prefix.len().min(SHARED_WAL_MAGIC.len());
                if is_newest && prefix[..mlen] == SHARED_WAL_MAGIC[..mlen] {
                    seg_status = ActorWalSegmentChecksumStatus::TornTail;
                    detail = Some(format!("truncated header prefix ({remaining}B) at EOF"));
                    torn_tail_candidates.push(format!("{SHARED_WAL_DIR_NAME}/{fname}@{offset}"));
                } else {
                    seg_status = ActorWalSegmentChecksumStatus::Corrupt;
                    let msg = format!(
                        "corrupt trailing header (is_newest={is_newest}) at offset {offset} in {SHARED_WAL_DIR_NAME}/{fname}"
                    );
                    detail = Some(msg.clone());
                    corruption_findings.push(msg);
                }
                break;
            }
            let mut header = [0u8; HEADER_LEN];
            file.seek(SeekFrom::Start(offset))?;
            file.read_exact(&mut header)?;
            if &header[0..8] != SHARED_WAL_MAGIC {
                seg_status = ActorWalSegmentChecksumStatus::Corrupt;
                let msg = format!("bad shared WAL magic at offset {offset} in {SHARED_WAL_DIR_NAME}/{fname}");
                detail = Some(msg.clone());
                corruption_findings.push(msg);
                break;
            }
            let body_len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
            if body_len == 0 || body_len > MAX_FRAME_BODY_BYTES {
                seg_status = ActorWalSegmentChecksumStatus::Corrupt;
                let msg = format!(
                    "invalid shared WAL body_len ({body_len}) at offset {offset} in {SHARED_WAL_DIR_NAME}/{fname}"
                );
                detail = Some(msg.clone());
                corruption_findings.push(msg);
                break;
            }
            let frame_total = HEADER_LEN as u64 + body_len as u64;
            if remaining < frame_total {
                if is_newest {
                    seg_status = ActorWalSegmentChecksumStatus::TornTail;
                    detail = Some(format!(
                        "truncated frame body ({remaining}/{frame_total}B) at EOF"
                    ));
                    torn_tail_candidates.push(format!("{SHARED_WAL_DIR_NAME}/{fname}@{offset}"));
                } else {
                    seg_status = ActorWalSegmentChecksumStatus::Corrupt;
                    let msg = format!(
                        "truncated frame in sealed shared WAL segment {SHARED_WAL_DIR_NAME}/{fname} at offset {offset}"
                    );
                    detail = Some(msg.clone());
                    corruption_findings.push(msg);
                }
                break;
            }
            let expected_crc = u64::from_le_bytes(header[12..20].try_into().unwrap());
            let mut body = vec![0u8; body_len];
            file.read_exact(&mut body)?;
            if xxh3_64(&body) != expected_crc {
                seg_status = ActorWalSegmentChecksumStatus::Corrupt;
                let msg = format!(
                    "shared WAL checksum mismatch at offset {offset} in {SHARED_WAL_DIR_NAME}/{fname}"
                );
                detail = Some(msg.clone());
                corruption_findings.push(msg);
                break;
            }
            match decode_shared_batch_body(&body) {
                Ok((regs, appends)) => {
                    let mut frame_bad = false;
                    for (slot_id, pid) in regs {
                        let key = (pid.entity_type().to_owned(), pid.entity_id().to_owned());
                        if let Some(ex) = slot_to_id.get(&slot_id) {
                            if ex != &key {
                                frame_bad = true;
                                corruption_findings.push(format!(
                                    "conflicting slot_id {slot_id} registration in {SHARED_WAL_DIR_NAME}/{fname}"
                                ));
                            }
                        } else if let Some(ex_slot) = id_to_slot.get(&key) {
                            if *ex_slot != slot_id {
                                frame_bad = true;
                                corruption_findings.push(format!(
                                    "conflicting PersistenceId {pid} slot in {SHARED_WAL_DIR_NAME}/{fname}"
                                ));
                            }
                        } else {
                            slot_to_id.insert(slot_id, key.clone());
                            id_to_slot.insert(key, slot_id);
                        }
                    }
                    for (slot_id, start_seq, events) in appends {
                        let Some(key) = slot_to_id.get(&slot_id).cloned() else {
                            frame_bad = true;
                            corruption_findings.push(format!(
                                "unregistered slot_id {slot_id} in {SHARED_WAL_DIR_NAME}/{fname}"
                            ));
                            continue;
                        };
                        let expected = stream_heads.get(&key).copied().unwrap_or(0);
                        if start_seq != expected {
                            frame_bad = true;
                            corruption_findings.push(format!(
                                "sequence mismatch for {}/{} in {SHARED_WAL_DIR_NAME}/{fname}: expected {expected}, got {start_seq}",
                                key.0, key.1
                            ));
                            continue;
                        }
                        let cnt = events.len() as u64;
                        let Some(end_seq) = start_seq.checked_add(cnt) else {
                            frame_bad = true;
                            corruption_findings.push("shared WAL sequence overflow".to_string());
                            continue;
                        };
                        stream_heads.insert(key, end_seq);
                        if first_seq.is_none() {
                            first_seq = Some(start_seq);
                        }
                        last_next = Some(end_seq);
                        event_count += cnt;
                    }
                    if frame_bad {
                        seg_status = ActorWalSegmentChecksumStatus::Corrupt;
                        break;
                    }
                    batch_count += 1;
                    offset += frame_total;
                }
                Err(e) => {
                    seg_status = ActorWalSegmentChecksumStatus::Corrupt;
                    let msg = format!(
                        "corrupt shared WAL body at offset {offset} in {SHARED_WAL_DIR_NAME}/{fname}: {e}"
                    );
                    detail = Some(msg.clone());
                    corruption_findings.push(msg);
                    break;
                }
            }
        }

        shared_segments.push(ActorWalSegmentReport {
            file_name: fname.clone(),
            segment_seq: *seg_seq,
            is_newest,
            obsolete: false,
            first_seq,
            next_seq: last_next,
            batch_count,
            event_count,
            unacknowledged_events: 0,
            size_bytes,
            valid_bytes: offset,
            trailing_bytes: size_bytes.saturating_sub(offset),
            checksum_status: seg_status,
            detail,
        });
    }

    // 6. Inspect streams/ snapshot dirs (reject symlinks, mixed per-stream WALs, dup IDs, snap ahead).
    let mut seen_ids: HashSet<(String, String)> = HashSet::new();
    if let Some(streams_root) = streams_root_opt {
        let sm = fs::symlink_metadata(streams_root)?;
        if sm.file_type().is_symlink() || !sm.file_type().is_dir() {
            corruption_findings.push("streams entry is a symlink or non-directory".to_string());
        } else {
            let mut bucket_paths = Vec::new();
            for be in fs::read_dir(streams_root)? {
                let be = be?;
                let bpath = be.path();
                let bmeta = fs::symlink_metadata(&bpath)?;
                let raw_b = be.file_name();
                let Some(bname) = raw_b.to_str() else {
                    corruption_findings.push(format!(
                        "non-UTF-8 bucket entry '{}' in {}",
                        raw_b.to_string_lossy(),
                        streams_root.display()
                    ));
                    continue;
                };
                if bmeta.file_type().is_symlink() || !bmeta.file_type().is_dir() {
                    corruption_findings.push(format!(
                        "unexpected bucket entry '{bname}' in {}",
                        streams_root.display()
                    ));
                    continue;
                }
                if !is_lower_hex_byte_pair(bname) {
                    corruption_findings.push(format!(
                        "unexpected bucket directory name '{bname}' in {}",
                        streams_root.display()
                    ));
                    continue;
                }
                bucket_paths.push((bname.to_string(), bpath));
            }
            bucket_paths.sort_by(|a, b| a.0.cmp(&b.0));

            for (bname, bpath) in bucket_paths {
                let mut slot_paths = Vec::new();
                for se in fs::read_dir(&bpath)? {
                    let se = se?;
                    let spath = se.path();
                    let smeta = fs::symlink_metadata(&spath)?;
                    let raw_s = se.file_name();
                    let Some(sname) = raw_s.to_str() else {
                        corruption_findings.push(format!(
                            "non-UTF-8 slot entry '{}' in {}",
                            raw_s.to_string_lossy(),
                            bpath.display()
                        ));
                        continue;
                    };
                    if smeta.file_type().is_symlink() || !smeta.file_type().is_dir() {
                        corruption_findings.push(format!(
                            "unexpected slot entry '{sname}' in {}",
                            bpath.display()
                        ));
                        continue;
                    }
                    slot_paths.push((sname.to_string(), spath));
                }
                slot_paths.sort_by(|a, b| a.0.cmp(&b.0));

                for (sname, spath) in slot_paths {
                    let mut slot_corrupt: Vec<String> = Vec::new();
                    let mut slot_torn: Vec<String> = Vec::new();
                    let mut slot_staging: Vec<String> = Vec::new();
                    let mut has_id = false;
                    let mut has_snap = false;
                    let mut has_sst_kvs = false;
                    for ie in fs::read_dir(&spath)? {
                        let ie = ie?;
                        let ipath = ie.path();
                        let imeta = fs::symlink_metadata(&ipath)?;
                        let raw_i = ie.file_name();
                        let Some(iname) = raw_i.to_str() else {
                            slot_corrupt.push(format!(
                                "non-UTF-8 entry '{}' in {STREAMS_DIR_NAME}/{bname}/{sname}",
                                raw_i.to_string_lossy()
                            ));
                            continue;
                        };
                        if imeta.file_type().is_symlink() {
                            slot_corrupt.push(format!(
                                "unexpected symlink '{iname}' in {STREAMS_DIR_NAME}/{bname}/{sname}"
                            ));
                            continue;
                        }
                        if iname == SST_KVS_DIR_NAME {
                            if !imeta.file_type().is_dir() {
                                slot_corrupt.push(format!(
                                    "{SST_KVS_DIR_NAME} is not a directory in {STREAMS_DIR_NAME}/{bname}/{sname}"
                                ));
                            } else {
                                has_sst_kvs = true;
                            }
                            continue;
                        }
                        if !imeta.file_type().is_file() {
                            slot_corrupt.push(format!(
                                "unexpected non-file or symlink '{iname}' in {STREAMS_DIR_NAME}/{bname}/{sname}"
                            ));
                            continue;
                        }
                        if iname == ID_FILE_NAME {
                            has_id = true;
                        } else if iname == SNAP_FILE_NAME {
                            has_snap = true;
                        } else if iname.ends_with(".tmp") {
                            slot_staging.push(iname.to_string());
                            staging_files.push(format!("{STREAMS_DIR_NAME}/{bname}/{sname}/{iname}"));
                        } else if iname.starts_with("wal_") && iname.ends_with(".log") {
                            slot_corrupt.push(format!(
                                "mixed WAL root: unexpected per-stream WAL '{iname}' inside {STREAMS_DIR_NAME}/{bname}/{sname}"
                            ));
                        } else {
                            slot_corrupt.push(format!(
                                "unexpected file '{iname}' in shared-WAL stream dir {STREAMS_DIR_NAME}/{bname}/{sname}"
                            ));
                        }
                    }
                    if has_snap && has_sst_kvs {
                        slot_corrupt.push(format!(
                            "mixed snapshot.dat and sst_kvs/ in {STREAMS_DIR_NAME}/{bname}/{sname}"
                        ));
                    }
                    let id_summary = if has_id {
                        inspect_id_file(&spath.join(ID_FILE_NAME)).0
                    } else {
                        ActorWalIdentitySummary {
                            exists: false,
                            valid: false,
                            entity_type: None,
                            entity_id: None,
                            size_bytes: 0,
                            error: (has_snap || has_sst_kvs).then(|| "missing id.bin".to_string()),
                        }
                    };
                    if (has_snap || has_sst_kvs) && !has_id {
                        slot_corrupt.push(format!(
                            "stream dir {STREAMS_DIR_NAME}/{bname}/{sname} lacks id.bin"
                        ));
                    }
                    if id_summary.exists && !id_summary.valid {
                        slot_corrupt.push(format!(
                            "corrupt id.bin in {STREAMS_DIR_NAME}/{bname}/{sname}: {}",
                            id_summary.error.as_deref().unwrap_or("invalid")
                        ));
                    }
                    let id_key = match (&id_summary.entity_type, &id_summary.entity_id) {
                        (Some(t), Some(e)) if id_summary.valid => Some((t.clone(), e.clone())),
                        _ => None,
                    };
                    if let Some(ref k) = id_key {
                        if !seen_ids.insert(k.clone()) {
                            slot_corrupt.push(format!(
                                "duplicate stream directory for {}/{} at {STREAMS_DIR_NAME}/{bname}/{sname}",
                                k.0, k.1
                            ));
                        }
                    }
                    let snap_summary = if has_snap {
                        inspect_snapshot_file(&spath.join(SNAP_FILE_NAME))
                    } else {
                        ActorWalSnapshotSummary {
                            exists: false,
                            valid: true,
                            size_bytes: 0,
                            next_seq_no: None,
                            manifest: None,
                            schema_version: None,
                            error: None,
                        }
                    };
                    if snap_summary.exists && !snap_summary.valid {
                        slot_corrupt.push(format!(
                            "corrupt snapshot.dat in {STREAMS_DIR_NAME}/{bname}/{sname}: {}",
                            snap_summary.error.as_deref().unwrap_or("invalid")
                        ));
                    }
                    let sst_kvs = if has_sst_kvs {
                        let rep = inspect_sst_kvs_dir_read_only(&spath.join(SST_KVS_DIR_NAME))?;
                        for s in &rep.staging_files {
                            slot_staging.push(format!("{SST_KVS_DIR_NAME}/{s}"));
                            staging_files.push(format!(
                                "{STREAMS_DIR_NAME}/{bname}/{sname}/{SST_KVS_DIR_NAME}/{s}"
                            ));
                        }
                        for t in &rep.torn_tail_candidates {
                            let label = format!("{STREAMS_DIR_NAME}/{bname}/{sname}:{SST_KVS_DIR_NAME}/{t}");
                            slot_torn.push(label.clone());
                            torn_tail_candidates.push(label);
                        }
                        for c in &rep.corruption_findings {
                            slot_corrupt.push(format!("{SST_KVS_DIR_NAME}: {c}"));
                        }
                        Some(rep)
                    } else {
                        None
                    };
                    let recovered_head = id_key
                        .as_ref()
                        .and_then(|k| stream_heads.get(k).copied())
                        .unwrap_or(0);
                    if let (Some(snap_seq), true) = (snap_summary.next_seq_no, snap_summary.valid) {
                        if recovered_head > 0 && snap_seq > recovered_head {
                            slot_corrupt.push(format!(
                                "snapshot next_seq_no ({snap_seq}) exceeds shared WAL head ({recovered_head}) in {STREAMS_DIR_NAME}/{bname}/{sname}"
                            ));
                        }
                    }
                    if let Some(ref kvs_rep) = sst_kvs {
                        if kvs_rep.manifest_valid && recovered_head > 0 {
                            if let Some(m_seq) = kvs_rep.manifest_next_seq_no {
                                if m_seq > recovered_head {
                                    slot_corrupt.push(format!(
                                        "sst_kvs MANIFEST next_seq_no ({m_seq}) exceeds shared WAL head ({recovered_head}) in {STREAMS_DIR_NAME}/{bname}/{sname}"
                                    ));
                                }
                            }
                        }
                    }
                    if !has_id && !has_snap && !has_sst_kvs && slot_corrupt.is_empty() {
                        continue;
                    }
                    let s_status = if !slot_corrupt.is_empty() {
                        ActorWalVerifyStatus::Corrupt
                    } else if !slot_torn.is_empty() {
                        ActorWalVerifyStatus::TornTail
                    } else {
                        ActorWalVerifyStatus::Ok
                    };
                    corruption_findings.extend(slot_corrupt.iter().cloned());
                    streams.push(ActorWalStreamReport {
                        directory: spath.display().to_string(),
                        status: s_status,
                        identity: id_summary,
                        metadata: ActorWalMetaSummary {
                            exists: false,
                            valid: true,
                            size_bytes: 0,
                            acked_next_seq_no: recovered_head,
                            active_segment: wal_files.last().map_or(min_retained_segment, |(s, _, _)| *s),
                            compacted_up_to_seq_no: id_key
                                .as_ref()
                                .and_then(|k| stream_floors.get(k).copied())
                                .unwrap_or(0),
                            error: None,
                        },
                        snapshot: snap_summary,
                        sst_kvs,
                        recovered_head_seq_no: recovered_head,
                        segments: Vec::new(),
                        orphan_segments: Vec::new(),
                        staging_files: slot_staging,
                        torn_tail_candidates: slot_torn,
                        corruption_findings: slot_corrupt,
                    });
                }
            }
        }
    }

    staging_files.sort();
    let status = if !corruption_findings.is_empty() {
        ActorWalVerifyStatus::Corrupt
    } else if !torn_tail_candidates.is_empty() {
        ActorWalVerifyStatus::TornTail
    } else {
        ActorWalVerifyStatus::Ok
    };

    Ok(ActorWalInspectionReport {
        directory,
        engine: "actor".to_string(),
        layout: "shared_log".to_string(),
        status,
        streams,
        shared_segments,
        staging_files,
        torn_tail_candidates,
        corruption_findings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::num::NonZeroU64;
    use std::sync::atomic::{AtomicU64, Ordering};

    use tellus::{
        EncodedEvent, EncodedSnapshot, EventStore, SchemaVersion, SeqNo, SnapshotStore, Versioned,
    };

    use crate::cluster::actor::persistence::{
        shard_persistence_id, wal_segment_file_name, ActorWalConfig, ActorWalStore,
        ShardDurableSnapshot, ShardWalEvent,
    };

    static INSPECT_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> std::path::PathBuf {
        let id = INSPECT_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "homekv-actor-wal-inspect-{}-{}-{id}",
            std::process::id(),
            label
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn snapshot_tree(root: &Path) -> BTreeMap<String, Vec<u8>> {
        fn walk(base: &Path, cur: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
            for entry in fs::read_dir(cur).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                let rel = path.strip_prefix(base).unwrap().to_string_lossy().into_owned();
                let meta = fs::symlink_metadata(&path).unwrap();
                if meta.file_type().is_symlink() {
                    out.insert(rel, b"<symlink>".to_vec());
                } else if meta.is_dir() {
                    out.insert(format!("{rel}/"), Vec::new());
                    walk(base, &path, out);
                } else {
                    out.insert(rel, fs::read(&path).unwrap());
                }
            }
        }
        let mut out = BTreeMap::new();
        walk(root, root, &mut out);
        out
    }

    #[tokio::test]
    async fn wal_inspect_zero_mutation_healthy_torn_tail_and_corruption_matrix() {
        let dir = temp_dir("matrix");
        let id = shard_persistence_id(1, 3);
        let cfg = ActorWalConfig::new(&dir)
            .with_fsync(true)
            .with_segment_max_bytes(64)
            .with_snapshot_every_n_events(NonZeroU64::new(10));
        let store = ActorWalStore::open(cfg).unwrap();
        let ev = |b: u8| EncodedEvent {
            manifest: "homekv.actor.shard.event".into(),
            schema_version: SchemaVersion::new(1),
            payload: vec![b; 48],
        };
        store.append(&id, SeqNo::ZERO, vec![ev(1)]).await.unwrap();
        store.append(&id, SeqNo::new(1), vec![ev(2)]).await.unwrap();
        store
            .save(
                &id,
                SeqNo::new(2),
                EncodedSnapshot {
                    manifest: ShardDurableSnapshot::MANIFEST.into(),
                    schema_version: SchemaVersion::new(1),
                    payload: vec![7, 8, 9],
                },
            )
            .await
            .unwrap();
        let _ = ShardWalEvent::FencePromised {
            epoch: 0,
            fence: crate::cluster::actor::consensus::Ballot::ZERO,
            as_of_ts_ms: 0,
        };
        let stream_dir = store.stream_dir(&id).unwrap();
        drop(store);

        assert!(looks_like_actor_wal_dir(&dir));
        assert!(looks_like_actor_wal_dir(&stream_dir));

        // 1. Healthy store root + single stream dir.
        let before = snapshot_tree(&dir);
        let report = inspect_actor_wal_dir(&dir).unwrap();
        assert_eq!(report.status, ActorWalVerifyStatus::Ok);
        assert_eq!(report.engine, "actor");
        assert_eq!(report.streams.len(), 1);
        assert_eq!(report.streams[0].recovered_head_seq_no, 2);
        assert_eq!(snapshot_tree(&dir), before);

        let srep = inspect_actor_stream_dir(&stream_dir).unwrap();
        assert_eq!(srep.status, ActorWalVerifyStatus::Ok);
        assert_eq!(snapshot_tree(&dir), before);

        // 2. Orphan *.tmp + newest-segment torn tail -> TornTail, ZERO mutations!
        let seg0 = stream_dir.join(wal_segment_file_name(0));
        let seg1 = stream_dir.join(wal_segment_file_name(1));
        fs::write(stream_dir.join("snapshot.dat.tmp"), b"orphan").unwrap();
        let orig_seg1 = fs::read(&seg1).unwrap();
        let mut torn_seg1 = orig_seg1.clone();
        torn_seg1.extend_from_slice(&WAL_MAGIC[..5]);
        fs::write(&seg1, &torn_seg1).unwrap();

        let before_torn = snapshot_tree(&dir);
        let r_torn = inspect_actor_wal_dir(&dir).unwrap();
        assert_eq!(r_torn.status, ActorWalVerifyStatus::TornTail);
        assert_eq!(r_torn.staging_files.len(), 1);
        assert_eq!(r_torn.torn_tail_candidates.len(), 1);
        assert!(r_torn.corruption_findings.is_empty());
        assert_eq!(snapshot_tree(&dir), before_torn);
        fs::write(&seg1, &orig_seg1).unwrap();
        let _ = fs::remove_file(stream_dir.join("snapshot.dat.tmp"));

        // 3. Sealed segment torn tail -> Corrupt (R3)!
        let orig_seg0 = fs::read(&seg0).unwrap();
        let mut torn_seg0 = orig_seg0.clone();
        torn_seg0.extend_from_slice(&WAL_MAGIC[..4]);
        fs::write(&seg0, &torn_seg0).unwrap();
        let r_sealed = inspect_actor_wal_dir(&dir).unwrap();
        assert_eq!(r_sealed.status, ActorWalVerifyStatus::Corrupt);
        fs::write(&seg0, &orig_seg0).unwrap();

        // 4. Truncated acknowledged prefix (seg1 emptied) -> Corrupt!
        fs::write(&seg1, b"").unwrap();
        let r_trunc = inspect_actor_wal_dir(&dir).unwrap();
        assert_eq!(r_trunc.status, ActorWalVerifyStatus::Corrupt);
        fs::write(&seg1, &orig_seg1).unwrap();

        // 5. Uppercase hex WAL filename -> Corrupt!
        let upper = stream_dir.join("wal_000000000000000A.log");
        fs::write(&upper, b"").unwrap();
        let r_upper = inspect_actor_wal_dir(&dir).unwrap();
        assert_eq!(r_upper.status, ActorWalVerifyStatus::Corrupt);
        let _ = fs::remove_file(&upper);

        // 6. Oversized header (> 256 MiB) in snapshot.dat -> Corrupt without OOM!
        let snap_path = stream_dir.join(SNAP_FILE_NAME);
        let orig_snap = fs::read(&snap_path).unwrap();
        let mut huge_hdr = [0u8; HEADER_LEN];
        huge_hdr[0..8].copy_from_slice(SNAP_MAGIC);
        huge_hdr[8..12].copy_from_slice(&((MAX_FRAME_BODY_BYTES as u32) + 1).to_le_bytes());
        fs::write(&snap_path, huge_hdr).unwrap();
        let r_huge = inspect_actor_wal_dir(&dir).unwrap();
        assert_eq!(r_huge.status, ActorWalVerifyStatus::Corrupt);
        fs::write(&snap_path, &orig_snap).unwrap();

        // 7. Symlink inside stream dir -> Corrupt (never followed)!
        #[cfg(unix)]
        {
            let link = stream_dir.join("evil_link");
            std::os::unix::fs::symlink(&dir, &link).unwrap();
            let r_link = inspect_actor_wal_dir(&dir).unwrap();
            assert_eq!(r_link.status, ActorWalVerifyStatus::Corrupt);
            let _ = fs::remove_file(&link);
        }

        // 8. Non-UTF-8 entry inside stream dir -> Corrupt!
        #[cfg(unix)]
        {
            use std::ffi::OsStr;
            use std::os::unix::ffi::OsStrExt;
            let bad = stream_dir.join(OsStr::from_bytes(b"bad-\xff.bin"));
            fs::write(&bad, b"x").unwrap();
            let r_utf8 = inspect_actor_wal_dir(&dir).unwrap();
            assert_eq!(r_utf8.status, ActorWalVerifyStatus::Corrupt);
            let _ = fs::remove_file(&bad);
        }

        let _ = fs::remove_dir_all(&dir);
    }
}
