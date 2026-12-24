//! `merge` command: export a tree with optional WAL replay.
//!
//! This is the full rescue pipeline:
//!
//! 1. Run key-order traversal (`walk_tree_in_order`) to collect all key-value
//!    pairs from the page pool into a `BTreeMap`.
//! 2. If `--include-wal`, read all WAL segments and replay records on top of
//!    the map (PUT = upsert, DELETE = remove).
//! 3. Output the merged stream in kv or json format.
//!
//! Bad pages during traversal are skipped with a summary note at the end.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io::Write;

use crate::cli::Globals;
use crate::dir;
use crate::error::{Result, ScannerError};
use crate::output::{self, JsonObject, OutputMode};
use crate::pid::Locate;
use crate::tree;
use crate::wal;

pub fn run<W: Write>(
    globals: &Globals,
    tree_root: u64,
    format: MergeFormat,
    include_wal: bool,
    db_filter: Option<String>,
    table_filter: Option<String>,
    mut out: W,
) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;
    if !include_wal && (db_filter.is_some() || table_filter.is_some()) {
        return Err(ScannerError::InvalidFlags(
            "merge: --db/--table only scope WAL replay and require --include-wal".into(),
        ));
    }

    // Phase 1: collect all key-value pairs from the page pool
    // ⭐ 审计 P2-新: 遍历全部 shard — vpid 空间 per-shard, 同一 root 在各
    // shard 各一棵树, 合起来才是全量数据; 相同 pkey 跨 shard 不应出现
    // (hash 路由), 若出现按后写覆盖 (与 append-only 模型一致).
    let merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let merged_ref = RefCell::new(merged);
    let ok_ref = RefCell::new(0u64);
    let bad_ref = RefCell::new(0u64);
    let unread_ref = RefCell::new(0u64);

    for shard in &layout.shards {
        let locate = Locate::open_with_override(shard, globals.block_file_id_override)?;
        let summary = tree::walk_tree_in_order(
            shard,
            &locate,
            tree_root,
            globals.is_strict(),
            |key, value| {
                let mut m = merged_ref.borrow_mut();
                m.insert(key.to_vec(), value.to_vec());
                *ok_ref.borrow_mut() += 1;
            },
        );
        *bad_ref.borrow_mut() += summary.bad;
        *unread_ref.borrow_mut() += summary.unread;
    }

    let page_pool_bad = bad_ref.into_inner() + unread_ref.into_inner();
    let page_pool_ok = ok_ref.into_inner();
    let mut merged = merged_ref.into_inner();

    // Phase 2: optionally replay WAL
    let mut wal_puts: u64 = 0;
    let mut wal_dels: u64 = 0;
    let mut wal_bad: u64 = 0;
    let mut wal_skipped_other_table: u64 = 0;

    if include_wal {
        // WAL segments are per-shard and shared by every table in the shard,
        // and pkey bytes carry no table prefix. Replaying other tables' records
        // would insert foreign keys, overwrite same-key rows, or delete them,
        // so scope replay to the table that owns `tree_root`.
        let (target_db, target_table) = resolve_wal_target(
            &layout,
            globals,
            tree_root,
            db_filter.as_deref(),
            table_filter.as_deref(),
        )?;
        // Collect all WAL segments (top-level + per-shard, 全部 shard)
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

        // First pass: decode each segment once and report torn tails / corrupt
        // frames. A rescue export must never look complete when the WAL was
        // truncated, so damage is counted instead of silently dropped.
        let mut scans: Vec<wal::SegmentScan> = Vec::with_capacity(segments.len());
        let mut committed: std::collections::HashSet<u64> = std::collections::HashSet::new();
        for seg in &segments {
            let data = match std::fs::read(&seg.path) {
                Ok(data) => data,
                Err(e) => {
                    match globals.output_mode() {
                        OutputMode::Human => {
                            writeln!(&mut out, "[WAL-READ-ERROR] {}: {e}", seg.path.display()).ok();
                        }
                        OutputMode::Json => {
                            let obj = JsonObject::new()
                                .field("type", "wal_read_error")
                                .field("path", seg.path.display().to_string())
                                .field("error", e.to_string());
                            output::json_row(&mut out, &obj).ok();
                        }
                    }
                    wal_bad += 1;
                    continue;
                }
            };
            let scan = wal::scan_segment(&data);
            match scan.end {
                wal::SegmentEnd::CleanEof | wal::SegmentEnd::Complete { .. } => {}
                wal::SegmentEnd::TornTail { offset } => {
                    match globals.output_mode() {
                        OutputMode::Human => {
                            writeln!(
                                &mut out,
                                "[WAL-TORN-TAIL] {} offset={offset}",
                                seg.path.display()
                            )
                            .ok();
                        }
                        OutputMode::Json => {
                            let obj = JsonObject::new()
                                .field("type", "wal_torn_tail")
                                .field("path", seg.path.display().to_string())
                                .field("offset", offset as u64);
                            output::json_row(&mut out, &obj).ok();
                        }
                    }
                    wal_bad += 1;
                }
                wal::SegmentEnd::Corrupt { offset, reason } => {
                    match globals.output_mode() {
                        OutputMode::Human => {
                            writeln!(
                                &mut out,
                                "[WAL-CORRUPT] {} offset={offset} reason={reason}",
                                seg.path.display()
                            )
                            .ok();
                        }
                        OutputMode::Json => {
                            let obj = JsonObject::new()
                                .field("type", "wal_corrupt")
                                .field("path", seg.path.display().to_string())
                                .field("offset", offset as u64)
                                .field("reason", reason);
                            output::json_row(&mut out, &obj).ok();
                        }
                    }
                    wal_bad += 1;
                }
            }
            for rec in &scan.records {
                if rec.kind == wal::WalRecordKind::TxnCommit {
                    committed.insert(rec.txn_id);
                }
            }
            scans.push(scan);
        }

        // Second pass: replay only committed records, matching engine semantics.
        for scan in &scans {
            for rec in &scan.records {
                if !matches!(rec.kind, wal::WalRecordKind::TxnCommit)
                    && rec.txn_id != 0
                    && !committed.contains(&rec.txn_id)
                {
                    continue;
                }
                let is_kv = matches!(
                    rec.kind,
                    wal::WalRecordKind::SegmentPut | wal::WalRecordKind::SegmentDelete
                );
                if is_kv && (rec.db != target_db || rec.table != target_table) {
                    wal_skipped_other_table += 1;
                    continue;
                }
                match rec.kind {
                    wal::WalRecordKind::SegmentPut => {
                        if let Some(val) = &rec.value {
                            merged.insert(rec.pkey.clone(), val.clone());
                            wal_puts += 1;
                        }
                    }
                    wal::WalRecordKind::SegmentDelete => {
                        merged.remove(&rec.pkey);
                        wal_dels += 1;
                    }
                    // TxnCommit and vector records do not carry segment-tree KV data.
                    wal::WalRecordKind::TxnCommit
                    | wal::WalRecordKind::VectorPut
                    | wal::WalRecordKind::VectorDelete => {}
                }
            }
        }
    }

    // Phase 3: output merged stream
    let mut row_count: u64 = 0;
    for (key, value) in &merged {
        match format {
            MergeFormat::Kv => {
                let k_hex = hex::encode(key);
                let v_hex = hex::encode(value);
                writeln!(&mut out, "{}\t{}", k_hex, v_hex).ok();
            }
            MergeFormat::Json => {
                let k_hex = hex::encode(key);
                let v_hex = hex::encode(value);
                writeln!(&mut out, r#"{{"key":"{}","value":"{}"}}"#, k_hex, v_hex).ok();
            }
        }
        row_count += 1;
    }

    // Summary
    match globals.output_mode() {
        OutputMode::Human => {
            writeln!(
                &mut out,
                "[MERGE-SUMMARY] page_pool: {} ok, {} bad; wal: {} puts, {} dels, {} bad, {} other-table skipped; total rows: {}",
                page_pool_ok,
                page_pool_bad,
                wal_puts,
                wal_dels,
                wal_bad,
                wal_skipped_other_table,
                row_count
            )
            .ok();
            if wal_bad > 0 {
                writeln!(
                    &mut out,
                    "[WAL-DAMAGED] {} WAL segment(s) had damage; merged output may be incomplete",
                    wal_bad
                )
                .ok();
            }
        }
        OutputMode::Json => {
            let obj = JsonObject::new()
                .field("type", "summary")
                .field("page_pool_ok", page_pool_ok)
                .field("page_pool_bad", page_pool_bad)
                .field("wal_puts", wal_puts)
                .field("wal_dels", wal_dels)
                .field("wal_bad", wal_bad)
                .field("wal_skipped_other_table", wal_skipped_other_table)
                .field("rows", row_count);
            output::json_row(&mut out, &obj).ok();
        }
    }

    let zero_rows_bad_pages = row_count == 0 && page_pool_bad > 0;
    if zero_rows_bad_pages && matches!(globals.output_mode(), OutputMode::Human) {
        writeln!(
            &mut out,
            "merge: zero rows emitted (all pages were bad or unreadable)"
        )
        .ok();
    }
    if wal_bad > 0 || zero_rows_bad_pages {
        Ok(1)
    } else {
        Ok(0)
    }
}

/// Output format for the merge stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeFormat {
    /// `hex_key \t hex_value \n`
    Kv,
    /// `{"key":"hex...","value":"hex..."} \n`
    Json,
}

impl MergeFormat {
    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "kv" | "KV" => Some(MergeFormat::Kv),
            "json" | "JSON" => Some(MergeFormat::Json),
            _ => None,
        }
    }
}

/// Resolve the (db, table) that owns `tree_root` so WAL replay can be scoped.
///
/// Explicit `--db`/`--table` wins (needed when the catalog is unreadable in a
/// rescue), but a readable catalog must confirm it: replaying a table that does
/// not own `tree_root` would mix another table's records, which is exactly what
/// this scoping exists to prevent. Ambiguity or a miss is an error rather than
/// a fallback.
fn resolve_wal_target(
    layout: &dir::DataDir,
    globals: &Globals,
    tree_root: u64,
    db_filter: Option<&str>,
    table_filter: Option<&str>,
) -> Result<(String, String)> {
    // Every (db, table, root) the catalog still describes, deduped across
    // shards. A damaged catalog may yield nothing, which is why readability is
    // tracked separately from an empty result.
    let mut catalog: Vec<(String, String, u64)> = Vec::new();
    let mut catalog_readable = true;
    for shard in &layout.shards {
        let Ok(locate) = Locate::open_with_override(shard, globals.block_file_id_override) else {
            // A shard we cannot even open makes the catalog incomplete; one
            // clean shard must not hide another shard's damage.
            catalog_readable = false;
            continue;
        };
        let (found, readable) = crate::commands::rescue::discover_tables_checked(shard, &locate);
        catalog_readable &= readable;
        for (db, table, root) in found {
            if !catalog
                .iter()
                .any(|(d, t, r)| *d == db && *t == table && *r == root)
            {
                catalog.push((db, table, root));
            }
        }
    }

    if let (Some(db), Some(table)) = (db_filter, table_filter) {
        let owners: Vec<&(String, String, u64)> = catalog
            .iter()
            .filter(|(_, _, root)| *root == tree_root)
            .collect();
        if owners.is_empty() {
            // No owner to validate against. Replaying the caller's scope is
            // the only option in a rescue, but staying silent could mix
            // another table's WAL records if the root or table name was
            // mistyped.
            eprintln!(
                "warning: merge: catalog lists no table with root vpid {tree_root}; \
                 replaying WAL scoped to {db}.{table} as requested"
            );
        } else if !owners.iter().any(|(d, t, _)| d == db && t == table) {
            // Reject only when a fully readable catalog names a different
            // owner for this root. A damaged or partial catalog proves
            // nothing, and rescue is exactly when the operator must be able
            // to name the table by hand — but warn so a typo is not silent.
            let names = owners
                .iter()
                .map(|(d, t, _)| format!("{d}.{t}"))
                .collect::<Vec<_>>()
                .join(", ");
            if catalog_readable {
                return Err(ScannerError::InvalidFlags(format!(
                    "merge: catalog does not map root vpid {tree_root} to {db}.{table} (found {names}); \
                     pass the owning table or omit --db/--table"
                )));
            }
            eprintln!(
                "warning: merge: damaged catalog maps root vpid {tree_root} to {names}; \
                 replaying WAL scoped to {db}.{table} as requested"
            );
        }
        return Ok((db.to_string(), table.to_string()));
    }
    if db_filter.is_some() || table_filter.is_some() {
        return Err(ScannerError::InvalidFlags(
            "merge: pass both --db and --table (or neither) to scope WAL replay".into(),
        ));
    }

    let matches: Vec<&(String, String, u64)> = catalog
        .iter()
        .filter(|(_, _, root)| *root == tree_root)
        .collect();
    match matches.len() {
        1 => {
            let (db, table, _) = matches[0];
            if !catalog_readable {
                eprintln!(
                    "warning: merge: damaged catalog only partially maps root vpid {tree_root} \
                     to {db}.{table}; replaying WAL scoped to it as requested"
                );
            }
            Ok((db.clone(), table.clone()))
        }
        0 => Err(ScannerError::InvalidFlags(format!(
            "merge: cannot resolve which table owns root vpid {tree_root} \
             (catalog empty or unreadable); pass --db and --table to scope WAL replay"
        ))),
        _ => {
            let names = matches
                .iter()
                .map(|(db, table, _)| format!("{db}.{table}"))
                .collect::<Vec<_>>()
                .join(", ");
            Err(ScannerError::InvalidFlags(format!(
                "merge: root vpid {tree_root} matches multiple tables ({names}); \
                 pass --db and --table to scope WAL replay"
            )))
        }
    }
}
