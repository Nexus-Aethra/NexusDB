use std::io::Write;

use crate::cli::Globals;
use crate::dir;
use crate::error::{Result, ScannerError};
use crate::output::{human_row, human_summary, json_row, HumanRow, JsonObject};
use crate::segment::{self, read_handle_value, StoreDir, HANDLE_ALIVE};

use super::common::{emit_bad, store_matches};

// ======================= segment-verify =======================

pub fn segment_verify_run<W: Write>(
    globals: &Globals,
    db: Option<String>,
    shard_filter: Option<u32>,
    mut out: W,
) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;
    let mut total_errors = 0u64;
    let mut total_stores = 0usize;
    let mut total_handles = 0usize;
    for shard in &layout.shards {
        if shard_filter.is_some_and(|s| s != shard.id) {
            continue;
        }
        for store in segment::discover_stores(&shard.path) {
            if !store_matches(&store, &db) {
                continue;
            }
            total_stores += 1;
            let mut errors = 0u64;
            let snap =
                segment::load_handles(&store.handles_dir).map_err(|e| ScannerError::IoError {
                    path: store.handles_dir.clone(),
                    source: e,
                })?;
            let mut header_ok = true;
            let mut record_count = 0u64;
            let mut live_bytes = 0u64;
            for id in segment::list_segment_ids(&store.segments_dir) {
                let path = segment::segment_path(&store.segments_dir, id);
                match segment::scan_segment(&path) {
                    Ok(records) => {
                        record_count += records.len() as u64;
                        for rec in records {
                            if !rec.payload_crc_ok {
                                errors += 1;
                                emit_bad(
                                    &mut out,
                                    globals,
                                    "SEGMENT",
                                    shard.id,
                                    &format!(
                                        "db={} segment={} offset={} payload crc mismatch",
                                        store.db_name, id, rec.loc.offset
                                    ),
                                )?;
                            }
                        }
                    }
                    Err(e) => {
                        header_ok = false;
                        errors += 1;
                        emit_bad(
                            &mut out,
                            globals,
                            "SEGMENT",
                            shard.id,
                            &format!("db={} segment={} scan error: {e}", store.db_name, id),
                        )?;
                    }
                }
            }
            if snap.bad_pages > 0 || snap.bad_log_records > 0 {
                errors += (snap.bad_pages + snap.bad_log_records) as u64;
            }
            for (id, entry) in &snap.entries {
                total_handles += 1;
                let path = segment::segment_path(&store.segments_dir, entry.segment_id);
                if !path.exists() {
                    errors += 1;
                    emit_bad(
                        &mut out,
                        globals,
                        "HANDLE",
                        shard.id,
                        &format!(
                            "db={} data_id={} points to missing segment {}",
                            store.db_name, id, entry.segment_id
                        ),
                    )?;
                    continue;
                }
                match segment::read_record_at(&path, entry.loc()) {
                    Ok(rec) => {
                        live_bytes += rec.loc.len as u64;
                        if rec.header.data_id != *id {
                            errors += 1;
                            emit_bad(
                                &mut out,
                                globals,
                                "HANDLE",
                                shard.id,
                                &format!(
                                    "db={} data_id={} record header data_id={}",
                                    store.db_name, id, rec.header.data_id
                                ),
                            )?;
                        }
                        if !rec.payload_crc_ok {
                            errors += 1;
                            emit_bad(
                                &mut out,
                                globals,
                                "HANDLE",
                                shard.id,
                                &format!(
                                    "db={} data_id={} payload crc mismatch",
                                    store.db_name, id
                                ),
                            )?;
                        }
                        if entry.flags == HANDLE_ALIVE {
                            if let Err(e) = read_handle_value(&store, entry) {
                                errors += 1;
                                emit_bad(
                                    &mut out,
                                    globals,
                                    "HANDLE",
                                    shard.id,
                                    &format!(
                                        "db={} data_id={} value resolve error: {e}",
                                        store.db_name, id
                                    ),
                                )?;
                            }
                        }
                    }
                    Err(e) => {
                        errors += 1;
                        emit_bad(
                            &mut out,
                            globals,
                            "HANDLE",
                            shard.id,
                            &format!(
                                "db={} data_id={} loc segment={} offset={} len={} unreadable: {e}",
                                store.db_name, id, entry.segment_id, entry.offset, entry.len
                            ),
                        )?;
                    }
                }
            }
            total_errors += errors;
            record_verify_summary(
                &mut out,
                globals,
                shard.id,
                &store,
                &snap,
                record_count,
                live_bytes,
                errors,
                header_ok,
            )?;
        }
    }
    if total_errors > 0 && globals.is_strict() {
        return Err(ScannerError::BadPage(format!(
            "segment-verify: {total_errors} error(s)"
        )));
    }
    if matches!(globals.output_mode(), crate::output::OutputMode::Human) {
        human_summary(
            &mut out,
            &format!(
                "segment-verify: stores={total_stores} handles={total_handles} errors={total_errors}"
            ),
        )?;
    }
    Ok(0)
}

#[allow(clippy::too_many_arguments)]
fn record_verify_summary<W: Write>(
    out: &mut W,
    globals: &Globals,
    shard_id: u32,
    store: &StoreDir,
    snap: &segment::HandleSnapshot,
    records: u64,
    live_bytes: u64,
    errors: u64,
    header_ok: bool,
) -> Result<()> {
    match globals.output_mode() {
        crate::output::OutputMode::Human => {
            human_row(
                out,
                &HumanRow::new()
                    .field(format!("shard={shard_id}"))
                    .field(format!("db={}", store.db_name))
                    .field(format!("handles={}", snap.entries.len()))
                    .field(format!("records={records}"))
                    .field(format!("live_bytes={live_bytes}"))
                    .field(format!("page_crc_bad={}", snap.bad_pages))
                    .field(format!("log_bad={}", snap.bad_log_records))
                    .field(format!("header_ok={header_ok}"))
                    .field(format!("errors={errors}")),
            )?;
        }
        crate::output::OutputMode::Json => {
            json_row(
                out,
                &JsonObject::new()
                    .field("event", "segment_verify_summary")
                    .field("shard", shard_id as u64)
                    .field("db", store.db_name.clone())
                    .field("handles", snap.entries.len() as u64)
                    .field("records", records)
                    .field("live_bytes", live_bytes)
                    .field("page_crc_bad", snap.bad_pages as u64)
                    .field("log_bad", snap.bad_log_records as u64)
                    .field("header_ok", header_ok)
                    .field("errors", errors),
            )?;
        }
    }
    Ok(())
}
