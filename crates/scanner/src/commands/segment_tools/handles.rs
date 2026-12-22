use std::io::Write;

use crate::cli::Globals;
use crate::dir;
use crate::error::{Result, ScannerError};
use crate::output::{human_header, human_row, json_row, HumanRow, JsonObject};
use crate::segment;

use super::common::{emit_bad, store_matches};

// ======================= handle-dump =======================

pub fn handle_dump_run<W: Write>(
    globals: &Globals,
    db: Option<String>,
    shard_filter: Option<u32>,
    limit: Option<u64>,
    mut out: W,
) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;
    if matches!(globals.output_mode(), crate::output::OutputMode::Human) {
        human_header(
            &mut out,
            &[
                "shard", "db", "data_id", "flags", "seq", "segment", "offset", "len",
            ],
        )?;
    }
    let mut shown = 0u64;
    for shard in &layout.shards {
        if shard_filter.is_some_and(|s| s != shard.id) {
            continue;
        }
        for store in segment::discover_stores(&shard.path) {
            if !store_matches(&store, &db) {
                continue;
            }
            let snap =
                segment::load_handles(&store.handles_dir).map_err(|e| ScannerError::IoError {
                    path: store.handles_dir.clone(),
                    source: e,
                })?;
            if snap.bad_pages > 0 || snap.bad_log_records > 0 {
                emit_bad(
                    &mut out,
                    globals,
                    "HANDLE",
                    shard.id,
                    &format!(
                        "db={} bad_pages={} bad_log_records={}",
                        store.db_name, snap.bad_pages, snap.bad_log_records
                    ),
                )?;
            }
            for (id, e) in &snap.entries {
                if limit.is_some_and(|lim| shown >= lim) {
                    break;
                }
                shown += 1;
                match globals.output_mode() {
                    crate::output::OutputMode::Human => {
                        human_row(
                            &mut out,
                            &HumanRow::new()
                                .field(shard.id.to_string())
                                .field(store.db_name.clone())
                                .field(id.to_string())
                                .field(e.flags_name())
                                .field(e.seq.to_string())
                                .field(e.segment_id.to_string())
                                .field(e.offset.to_string())
                                .field(e.len.to_string()),
                        )?;
                    }
                    crate::output::OutputMode::Json => {
                        json_row(
                            &mut out,
                            &JsonObject::new()
                                .field("shard", shard.id as u64)
                                .field("db", store.db_name.clone())
                                .field("data_id", *id)
                                .field("flags", e.flags_name())
                                .field("seq", e.seq)
                                .field("segment", e.segment_id as u64)
                                .field("offset", e.offset as u64)
                                .field("len", e.len as u64),
                        )?;
                    }
                }
            }
        }
    }
    Ok(0)
}
