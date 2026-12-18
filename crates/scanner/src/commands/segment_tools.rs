//! SegmentV2 toolchain commands (offline inspection, verification, export,
//! and debug dump) for `nexusdb-scanner`.

use std::cell::RefCell;
use std::io::Write;

use crate::cli::Globals;
use crate::commands::export::ExportFormat;
use crate::dir::{self, ShardDir};
use crate::error::{Result, ScannerError};
use crate::meta::{self, TableDirEntry};
use crate::output::{human_header, human_row, human_summary, json_row, HumanRow, JsonObject};
use crate::page_io;
use crate::pid::{Locate, Strategy};
use crate::segment::{self, read_handle_value, StoreDir, HANDLE_ALIVE};
use crate::tree;

fn emit_bad<W: Write>(
    out: &mut W,
    globals: &Globals,
    kind: &str,
    shard_id: u32,
    detail: &str,
) -> Result<()> {
    match globals.output_mode() {
        crate::output::OutputMode::Human => {
            human_row(
                out,
                &HumanRow::new()
                    .field(format!("shard={shard_id}"))
                    .field(format!("[BAD-{kind}]"))
                    .field(detail),
            )?;
        }
        crate::output::OutputMode::Json => {
            json_row(
                out,
                &JsonObject::new()
                    .field("shard", shard_id as u64)
                    .field("bad", true)
                    .field("kind", kind)
                    .field("detail", detail),
            )?;
        }
    }
    Ok(())
}

fn store_matches(store: &StoreDir, db: &Option<String>) -> bool {
    match db {
        Some(d) => store.db_name == *d || store.db_label == *d,
        None => true,
    }
}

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

// ======================= export-table =======================

pub fn resolve_table_entry(
    shard: &ShardDir,
    locate: &Locate,
    db: &str,
    table: &str,
) -> Option<TableDirEntry> {
    let meta_buf = load_page(shard, locate, 0)?;
    let dbs = meta::decode_meta_page(&meta_buf).ok()?;
    let (_, td_root) = dbs.iter().find(|(name, _)| name == db)?;
    find_table_entry(shard, locate, *td_root, table)
}

fn load_page(shard: &ShardDir, locate: &Locate, vpid: u64) -> Option<Box<[u8]>> {
    let coord = locate.resolve(vpid, Strategy::MateThenArithmetic).ok()?;
    match page_io::read_page(shard, coord) {
        page_io::PageRead::Ok(b) => Some(b),
        _ => None,
    }
}

fn find_table_entry(
    shard: &ShardDir,
    locate: &Locate,
    table_dir_root: u64,
    table: &str,
) -> Option<TableDirEntry> {
    let leaves = collect_leaves(shard, locate, table_dir_root);
    for leaf_vpid in leaves {
        let Some(buf) = load_page(shard, locate, leaf_vpid) else {
            continue;
        };
        if let Ok(entries) = meta::list_table_dir_entries(&buf) {
            if let Some(e) = entries.into_iter().find(|e| e.name == table) {
                return Some(e);
            }
        }
    }
    None
}

fn collect_leaves(shard: &ShardDir, locate: &Locate, root: u64) -> Vec<u64> {
    let mut leaves = Vec::new();
    tree::walk_tree(shard, locate, root, false, |node| {
        if matches!(node.page_type, Some(page::PageType::Leaf)) {
            leaves.push(node.vpid);
        }
    });
    leaves
}

pub fn export_table_run<W: Write>(
    globals: &Globals,
    table: &str,
    db_filter: Option<String>,
    format: ExportFormat,
    mut out: W,
) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;
    let mut rows = 0u64;
    let mut found_table = false;
    for shard in &layout.shards {
        let locate = Locate::open_with_override(shard, globals.block_file_id_override)?;
        let Some(meta_buf) = load_page(shard, &locate, 0) else {
            continue;
        };
        let Ok(dbs) = meta::decode_meta_page(&meta_buf) else {
            continue;
        };
        for (db, td_root) in dbs {
            if db_filter.as_deref().is_some_and(|filter| filter != db) {
                continue;
            }
            let Some(entry) = find_table_entry(shard, &locate, td_root, table) else {
                continue;
            };
            found_table = true;
            let stores = segment::discover_stores(&shard.path);
            let Some(store) = stores.iter().find(|s| s.db_name == db) else {
                emit_bad(
                    &mut out,
                    globals,
                    "SEGMENT",
                    shard.id,
                    &format!("db={db} table={table} segment store missing"),
                )?;
                continue;
            };
            let snap =
                segment::load_handles(&store.handles_dir).map_err(|e| ScannerError::IoError {
                    path: store.handles_dir.clone(),
                    source: e,
                })?;
            let err_cell: RefCell<Option<String>> = RefCell::new(None);
            tree::walk_tree_in_order(
                shard,
                &locate,
                entry.root_vpid,
                globals.is_strict(),
                |key, value| {
                    if err_cell.borrow().is_some() {
                        return;
                    }
                    if value.len() != 8 {
                        *err_cell.borrow_mut() =
                            Some(format!("index value len {} != 8", value.len()));
                        return;
                    }
                    let data_id = u64::from_le_bytes(value.try_into().unwrap());
                    let Some(he) = snap.entries.get(&data_id) else {
                        return;
                    };
                    if he.flags != HANDLE_ALIVE {
                        return;
                    }
                    match read_handle_value(store, he) {
                        Ok(Some(v)) => {
                            emit_export_row(&mut out, format, key, &v).ok();
                            rows += 1;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            *err_cell.borrow_mut() =
                                Some(format!("data_id {data_id} value resolve error: {e}"));
                        }
                    }
                },
            );
            if let Some(e) = err_cell.into_inner() {
                emit_bad(&mut out, globals, "SEGMENT", shard.id, &e)?;
            }
        }
    }
    if !found_table {
        emit_bad(
            &mut out,
            globals,
            "TABLE",
            0,
            &format!("table '{table}' not found"),
        )?;
        return Ok(1);
    }
    if matches!(globals.output_mode(), crate::output::OutputMode::Human) {
        human_summary(&mut out, &format!("export-table: {rows} row(s)"))?;
    }
    Ok(0)
}

fn emit_export_row<W: Write>(
    out: &mut W,
    format: ExportFormat,
    key: &[u8],
    value: &[u8],
) -> std::io::Result<()> {
    let k = hex::encode(key);
    let v = hex::encode(value);
    match format {
        ExportFormat::Kv => writeln!(out, "{k}\t{v}"),
        ExportFormat::Json => writeln!(out, r#"{{"key":"{k}","value":"{v}"}}"#),
    }
}
