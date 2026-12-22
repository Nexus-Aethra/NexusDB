use std::io::Write;

use crate::cli::Globals;
use crate::dir;
use crate::error::Result;
use crate::output::{human_header, human_row, human_summary, json_row, HumanRow, JsonObject};
use crate::segment;

use super::common::{emit_bad, store_matches};

// ======================= segments =======================

pub fn segments_run<W: Write>(globals: &Globals, mut out: W) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;
    if matches!(globals.output_mode(), crate::output::OutputMode::Human) {
        human_header(
            &mut out,
            &[
                "shard",
                "db",
                "segment",
                "committed_bytes",
                "records",
                "max_lsn",
                "header_seq",
                "epoch",
                "state",
            ],
        )?;
    }
    let mut total = 0usize;
    let mut bad = 0usize;
    for shard in &layout.shards {
        for store in segment::discover_stores(&shard.path) {
            for id in segment::list_segment_ids(&store.segments_dir) {
                total += 1;
                let path = segment::segment_path(&store.segments_dir, id);
                let hdr = segment::read_segment_header(&path).ok().flatten();
                let state = if hdr.is_some() { "ok" } else { "bad-header" };
                if hdr.is_none() {
                    bad += 1;
                }
                match globals.output_mode() {
                    crate::output::OutputMode::Human => {
                        let h = hdr.unwrap_or_default();
                        human_row(
                            &mut out,
                            &HumanRow::new()
                                .field(shard.id.to_string())
                                .field(store.db_name.clone())
                                .field(id.to_string())
                                .field(h.committed_bytes.to_string())
                                .field(h.record_count.to_string())
                                .field(h.max_lsn.to_string())
                                .field(h.header_sequence.to_string())
                                .field(h.allocation_epoch.to_string())
                                .field(state),
                        )?;
                    }
                    crate::output::OutputMode::Json => {
                        let h = hdr.unwrap_or_default();
                        json_row(
                            &mut out,
                            &JsonObject::new()
                                .field("shard", shard.id as u64)
                                .field("db", store.db_name.clone())
                                .field("segment", id as u64)
                                .field("committed_bytes", h.committed_bytes)
                                .field("records", h.record_count)
                                .field("max_lsn", h.max_lsn)
                                .field("header_sequence", h.header_sequence)
                                .field("epoch", h.allocation_epoch)
                                .field("state", state),
                        )?;
                    }
                }
            }
        }
    }
    if matches!(globals.output_mode(), crate::output::OutputMode::Human) {
        human_summary(
            &mut out,
            &format!("segments: {total} segment file(s), {bad} bad header(s)"),
        )?;
    }
    Ok(0)
}

// ======================= segment-dump =======================

pub fn segment_dump_run<W: Write>(
    globals: &Globals,
    db: Option<String>,
    shard_filter: Option<u32>,
    segment_filter: Option<u32>,
    limit: Option<u64>,
    full_hex: bool,
    mut out: W,
) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;
    if matches!(globals.output_mode(), crate::output::OutputMode::Human) {
        human_header(
            &mut out,
            &[
                "shard",
                "db",
                "segment",
                "offset",
                "len",
                "kind",
                "data_id",
                "txn_id",
                "seq",
                "payload_len",
                "crc_ok",
                "payload_hex",
            ],
        )?;
    }
    let mut shown = 0u64;
    let mut errors = 0usize;
    for shard in &layout.shards {
        if shard_filter.is_some_and(|s| s != shard.id) {
            continue;
        }
        for store in segment::discover_stores(&shard.path) {
            if !store_matches(&store, &db) {
                continue;
            }
            for id in segment::list_segment_ids(&store.segments_dir) {
                if segment_filter.is_some_and(|s| s != id) {
                    continue;
                }
                let path = segment::segment_path(&store.segments_dir, id);
                match segment::scan_segment(&path) {
                    Ok(records) => {
                        for mut rec in records {
                            rec.loc.segment_id = id;
                            if limit.is_some_and(|lim| shown >= lim) {
                                break;
                            }
                            shown += 1;
                            let payload_hex = if full_hex {
                                hex::encode(&rec.payload)
                            } else {
                                let n = rec.payload.len().min(64);
                                let mut s = hex::encode(&rec.payload[..n]);
                                if rec.payload.len() > n {
                                    s.push_str("...");
                                }
                                s
                            };
                            let kind = segment::record_kind_name(rec.header.kind);
                            match globals.output_mode() {
                                crate::output::OutputMode::Human => {
                                    human_row(
                                        &mut out,
                                        &HumanRow::new()
                                            .field(shard.id.to_string())
                                            .field(store.db_name.clone())
                                            .field(id.to_string())
                                            .field(rec.loc.offset.to_string())
                                            .field(rec.loc.len.to_string())
                                            .field(kind)
                                            .field(rec.header.data_id.to_string())
                                            .field(rec.header.txn_id.to_string())
                                            .field(rec.header.seq.to_string())
                                            .field(rec.header.payload_len.to_string())
                                            .field(rec.payload_crc_ok.to_string())
                                            .field(payload_hex),
                                    )?;
                                }
                                crate::output::OutputMode::Json => {
                                    json_row(
                                        &mut out,
                                        &JsonObject::new()
                                            .field("shard", shard.id as u64)
                                            .field("db", store.db_name.clone())
                                            .field("segment", id as u64)
                                            .field("offset", rec.loc.offset as u64)
                                            .field("len", rec.loc.len as u64)
                                            .field("kind", kind)
                                            .field("data_id", rec.header.data_id)
                                            .field("txn_id", rec.header.txn_id)
                                            .field("seq", rec.header.seq)
                                            .field("payload_len", rec.header.payload_len as u64)
                                            .field("crc_ok", rec.payload_crc_ok)
                                            .field("payload_hex", payload_hex),
                                    )?;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        errors += 1;
                        emit_bad(&mut out, globals, "SEGMENT", shard.id, &e)?;
                    }
                }
            }
        }
    }
    if matches!(globals.output_mode(), crate::output::OutputMode::Human) {
        human_summary(
            &mut out,
            &format!("segment-dump: {shown} record(s), {errors} bad segment(s)"),
        )?;
    }
    Ok(0)
}
