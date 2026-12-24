//! `wal dump` command: decode current v2/v3 WAL segment files.
//!
//! Reads each segment file and decodes every record. `wal::scan_segment`
//! only yields records whose CRC has already been verified and whose payload
//! decoded cleanly, so there is no per-record CRC column. Corrupt or torn
//! tails and v3 header/filename identity mismatches are reported instead of
//! being silently ignored.

use std::io::Write;
use std::path::Path;

use crate::cli::Globals;
use crate::dir;
use crate::error::Result;
use crate::output::{self, HumanRow, JsonObject, JsonValue};
use crate::wal;

pub fn run<W: Write>(
    globals: &Globals,
    seq: u64,
    to_seq: Option<u64>,
    limit: Option<u64>,
    mut out: W,
) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;

    let mut segments = Vec::new();
    for seg in &layout.top_level_wal {
        segments.push(seg);
    }
    for shard in &layout.shards {
        for seg in &shard.wal_segments {
            segments.push(seg);
        }
    }
    segments.sort_by_key(|s| (s.shard_id, s.seq));

    let end = to_seq.unwrap_or(seq);
    let segments: Vec<_> = segments
        .into_iter()
        .filter(|s| s.seq as u64 >= seq && s.seq as u64 <= end)
        .collect();

    if segments.is_empty() {
        writeln!(&mut out, "no WAL segments found in range {seq}..{end}").ok();
        return Ok(0);
    }

    let max_frames = limit.unwrap_or(u64::MAX);
    let mut frame_count: u64 = 0;
    let mut total_bad: u64 = 0;
    let mut limit_hit = false;

    for seg in &segments {
        let path = &seg.path;
        let seg_data = match std::fs::read(path) {
            Ok(d) => d,
            Err(e) => {
                writeln!(&mut out, "[WAL-READ-ERROR] {}: {e}", path.display()).ok();
                total_bad += 1;
                continue;
            }
        };
        let scan = wal::scan_segment(&seg_data);
        if let (Some(header_shard), Some(header_seq)) = (scan.shard_id, scan.segment_seq) {
            if header_shard != seg.shard_id || header_seq != seg.seq as u64 {
                emit_header_mismatch(
                    &mut out,
                    globals,
                    seg.shard_id,
                    seg.seq,
                    path,
                    header_shard,
                    header_seq,
                )?;
                total_bad += 1;
            }
        }
        for record in &scan.records {
            if frame_count >= max_frames {
                limit_hit = true;
                break;
            }
            emit_record(&mut out, globals, seg.shard_id, seg.seq, record)?;
            frame_count += 1;
        }
        if limit.is_some() && frame_count >= max_frames {
            limit_hit = true;
        }
        // Always inspect the segment tail, even after `--limit` is hit, so
        // trailing corruption is never hidden by truncation.
        match scan.end {
            wal::SegmentEnd::CleanEof => {}
            wal::SegmentEnd::Complete { .. } => {}
            wal::SegmentEnd::TornTail { offset } => {
                emit_torn_tail(&mut out, globals, seg.shard_id, seg.seq, path, offset)?;
                total_bad += 1;
            }
            wal::SegmentEnd::Corrupt { offset, reason } => {
                emit_corrupt(
                    &mut out,
                    globals,
                    seg.shard_id,
                    seg.seq,
                    path,
                    offset,
                    reason,
                )?;
                total_bad += 1;
            }
        }
    }

    if limit_hit {
        emit_limit(&mut out, globals, frame_count, max_frames)?;
    }

    if total_bad > 0 {
        match globals.output_mode() {
            output::OutputMode::Human => {
                writeln!(
                    &mut out,
                    "[WAL-SUMMARY] {} frames, {} bad/torn",
                    frame_count, total_bad
                )
                .ok();
            }
            output::OutputMode::Json => {
                let obj = JsonObject::new()
                    .field("type", "summary")
                    .field("frames", frame_count)
                    .field("bad", total_bad);
                output::json_row(&mut out, &obj).ok();
            }
        }
    }

    Ok(0)
}

/// Emit one decoded record. `wal::scan_segment` only yields records that
/// passed CRC verification, so there is no per-record CRC flag to display.
fn emit_record<W: Write>(
    out: &mut W,
    globals: &Globals,
    shard_id: u32,
    seq: u32,
    rec: &wal::WalRecord,
) -> std::io::Result<()> {
    let key_hex = hex::encode(&rec.pkey);
    let val_hex = rec.value.as_ref().map(hex::encode).unwrap_or_default();
    let op_str = match rec.kind {
        wal::WalRecordKind::SegmentPut => "PUT",
        wal::WalRecordKind::SegmentDelete => "DEL",
        wal::WalRecordKind::TxnCommit => "TXN_COMMIT",
        wal::WalRecordKind::VectorPut => "VECTOR_PUT",
        wal::WalRecordKind::VectorDelete => "VECTOR_DELETE",
    };

    match globals.output_mode() {
        output::OutputMode::Human => {
            let row = HumanRow::new()
                .field(shard_id.to_string())
                .field(seq.to_string())
                .field(op_str)
                .field(&rec.db)
                .field(&rec.table)
                .field(&key_hex)
                .field(&val_hex);
            output::human_row(out, &row)
        }
        output::OutputMode::Json => {
            let obj = JsonObject::new()
                .field("shard_id", JsonValue::U64(shard_id as u64))
                .field("seq", JsonValue::U64(seq as u64))
                .field("op", JsonValue::Str(op_str.into()))
                .field("lsn", JsonValue::U64(rec.lsn))
                .field("db", JsonValue::Str(rec.db.clone()))
                .field("table", JsonValue::Str(rec.table.clone()))
                .field("key", JsonValue::Str(key_hex))
                .field("value", JsonValue::Str(val_hex));
            output::json_row(out, &obj)
        }
    }
}

fn emit_torn_tail<W: Write>(
    out: &mut W,
    globals: &Globals,
    shard_id: u32,
    seq: u32,
    _path: &Path,
    byte_offset: usize,
) -> std::io::Result<()> {
    let msg = format!("[TORN-TAIL] shard={shard_id} seq={seq} offset={byte_offset}");
    match globals.output_mode() {
        output::OutputMode::Human => {
            let row = HumanRow::new().field(&msg);
            output::human_row(out, &row)
        }
        output::OutputMode::Json => {
            let obj = JsonObject::new()
                .field("shard_id", JsonValue::U64(shard_id as u64))
                .field("seq", JsonValue::U64(seq as u64))
                .field("torn_tail", JsonValue::Bool(true))
                .field("offset", JsonValue::U64(byte_offset as u64));
            output::json_row(out, &obj)
        }
    }
}

fn emit_header_mismatch<W: Write>(
    out: &mut W,
    globals: &Globals,
    file_shard: u32,
    file_seq: u32,
    path: &Path,
    header_shard: u32,
    header_seq: u64,
) -> std::io::Result<()> {
    let msg = format!(
        "[WAL-CORRUPT] header mismatch: path={} file_shard={file_shard} file_seq={file_seq} header_shard={header_shard} header_seq={header_seq}",
        path.display()
    );
    match globals.output_mode() {
        output::OutputMode::Human => {
            let row = HumanRow::new().field(&msg);
            output::human_row(out, &row)
        }
        output::OutputMode::Json => {
            let obj = JsonObject::new()
                .field("type", "wal_header_mismatch")
                .field("path", path.display().to_string())
                .field("shard_id", JsonValue::U64(file_shard as u64))
                .field("seq", JsonValue::U64(file_seq as u64))
                .field("header_shard_id", JsonValue::U64(header_shard as u64))
                .field("header_segment_seq", JsonValue::U64(header_seq));
            output::json_row(out, &obj)
        }
    }
}

fn emit_limit<W: Write>(
    out: &mut W,
    globals: &Globals,
    frames: u64,
    limit: u64,
) -> std::io::Result<()> {
    match globals.output_mode() {
        output::OutputMode::Human => {
            let row = HumanRow::new().field(format!(
                "[WAL-LIMIT] stopped after {frames} frames (limit={limit}); later frames not shown"
            ));
            output::human_row(out, &row)
        }
        output::OutputMode::Json => {
            let obj = JsonObject::new()
                .field("type", "wal_limit")
                .field("limit", limit)
                .field("frames", frames);
            output::json_row(out, &obj)
        }
    }
}

fn emit_corrupt<W: Write>(
    out: &mut W,
    globals: &Globals,
    shard_id: u32,
    seq: u32,
    _path: &Path,
    byte_offset: usize,
    reason: &str,
) -> std::io::Result<()> {
    let msg = format!("[CORRUPT] shard={shard_id} seq={seq} offset={byte_offset} reason={reason}");
    match globals.output_mode() {
        output::OutputMode::Human => {
            let row = HumanRow::new().field(&msg);
            output::human_row(out, &row)
        }
        output::OutputMode::Json => {
            let obj = JsonObject::new()
                .field("shard_id", JsonValue::U64(shard_id as u64))
                .field("seq", JsonValue::U64(seq as u64))
                .field("corrupt", JsonValue::Bool(true))
                .field("offset", JsonValue::U64(byte_offset as u64))
                .field("reason", JsonValue::Str(reason.into()));
            output::json_row(out, &obj)
        }
    }
}
