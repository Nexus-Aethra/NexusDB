use std::cell::RefCell;
use std::io::Write;

use crate::cli::Globals;
use crate::commands::export::ExportFormat;
use crate::dir::{self, ShardDir};
use crate::error::{Result, ScannerError};
use crate::meta::{self, TableDirEntry};
use crate::output::human_summary;
use crate::page_io;
use crate::pid::{Locate, Strategy};
use crate::segment::{self, read_handle_value, HANDLE_ALIVE};
use crate::tree;

use super::common::emit_bad;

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
