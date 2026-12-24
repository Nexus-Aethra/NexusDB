//! `rescue` command: one-click diagnosis and data-rescue entry point.
//!
//! Runs a full pipeline: inspect → dbs → verify every tree → blame every
//! bad page → produce a summary report with actionable advice.
//!
//! This is the command the user reaches for when the engine refuses to
//! open and they need to know "what's wrong and can I get my data out?".
//!
//! ⭐ 审计 P2-新: 遍历全部 shard (旧实现只救 shard_0 — 默认 6 shard 只救
//! 1/6). 每个 shard 独立发现表/验证树, 报告按 shard 分组汇总.

use std::collections::BTreeSet;
use std::io::Write;

use page::PageType;

use crate::cli::Globals;
use crate::dir;
use crate::error::Result;
use crate::output::{format_vpid, json_row, JsonObject};
use crate::page_decode::PageReport;
use crate::page_io;
use crate::pid::Locate;
use crate::tree::{self, WalkSummary};

/// (shard id, 该 shard 的表列表, 各表验证摘要).
type ShardReport = (u32, Vec<(String, String, u64)>, Vec<WalkSummary>);

pub fn run<W: Write>(globals: &Globals, mut out: W) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;

    // 逐 shard: 发现表 + 验证树
    let mut per_shard: Vec<ShardReport> = Vec::new();
    for shard in &layout.shards {
        let locate = Locate::open_with_override(shard, globals.block_file_id_override)?;
        let tables = discover_tables(shard, &locate);
        let mut summaries = Vec::with_capacity(tables.len());
        for (_, _, root_vpid) in &tables {
            summaries.push(tree::walk_tree(
                shard,
                &locate,
                *root_vpid,
                globals.is_strict(),
                |_node| {},
            ));
        }
        per_shard.push((shard.id, tables, summaries));
    }

    match globals.output_mode() {
        crate::output::OutputMode::Human => run_human(&mut out, globals, &layout, &per_shard),
        crate::output::OutputMode::Json => run_json(&mut out, &per_shard),
    }
    Ok(0)
}

fn run_human<W: Write>(
    out: &mut W,
    globals: &Globals,
    layout: &dir::DataDir,
    per_shard: &[ShardReport],
) {
    writeln!(out, "=== NexusDBScan Rescue Report ===").ok();
    writeln!(out, "data dir:   {}", layout.path.display()).ok();
    writeln!(out, "layout tag: {}", layout.layout_tag).ok();
    writeln!(out, "shards:     {}", layout.shards.len()).ok();
    writeln!(out, "WAL files:  {}", layout.top_level_wal.len()).ok();
    writeln!(out).ok();

    // Phase 1: discover tables via dbs logic
    writeln!(out, "--- Phase 1: Table discovery ---").ok();
    let total_tables: usize = per_shard.iter().map(|(_, t, _)| t.len()).sum();
    if total_tables == 0 {
        writeln!(out, "  (no tables found)").ok();
        writeln!(out).ok();
        return;
    }
    writeln!(out, "  found {} table(s)", total_tables).ok();
    for (shard_id, tables, _) in per_shard {
        for (db, table, root_vpid) in tables {
            writeln!(
                out,
                "    shard={} db={} table={} root_vpid={}",
                shard_id,
                db,
                table,
                format_vpid(*root_vpid, globals.hex_vpid)
            )
            .ok();
        }
    }
    writeln!(out).ok();

    // Phase 2: verify each tree
    writeln!(out, "--- Phase 2: Tree verification ---").ok();
    let mut total_visited: u64 = 0;
    let mut total_bad: u64 = 0;
    let mut total_unread: u64 = 0;
    let mut bad_tree_roots: Vec<(u32, String, String, u64, WalkSummary)> = Vec::new();

    for (shard_id, tables, summaries) in per_shard {
        for ((db, table, root_vpid), summary) in tables.iter().zip(summaries) {
            total_visited += summary.visited;
            total_bad += summary.bad;
            total_unread += summary.unread;
            writeln!(
                out,
                "  shard={} tree db={} table={} root_vpid={}: visited={} ok={} bad={} unread={} depth={}",
                shard_id,
                db,
                table,
                format_vpid(*root_vpid, globals.hex_vpid),
                summary.visited,
                summary.ok,
                summary.bad,
                summary.unread,
                summary.max_depth
            )
            .ok();
            if summary.bad > 0 || summary.unread > 0 {
                bad_tree_roots.push((
                    *shard_id,
                    db.clone(),
                    table.clone(),
                    *root_vpid,
                    summary.clone(),
                ));
            }
        }
    }
    writeln!(out).ok();
    writeln!(
        out,
        "  total: {} pages visited, {} bad, {} unreadable",
        total_visited, total_bad, total_unread
    )
    .ok();
    writeln!(out).ok();

    // Phase 3: blame each bad page
    writeln!(out, "--- Phase 3: Bad page impact analysis ---").ok();
    if bad_tree_roots.is_empty() {
        writeln!(out, "  no bad pages found — all trees are healthy").ok();
    } else {
        for (shard_id, db, table, root_vpid, summary) in &bad_tree_roots {
            writeln!(
                out,
                "  shard={} tree db={} table={} root_vpid={} has {} bad pages, {} unreadable",
                shard_id,
                db,
                table,
                format_vpid(*root_vpid, globals.hex_vpid),
                summary.bad,
                summary.unread
            )
            .ok();
        }
    }
    writeln!(out).ok();

    // Recovery advice
    writeln!(out, "--- Recovery advice ---").ok();
    if bad_tree_roots.is_empty() {
        writeln!(
            out,
            "  All trees appear healthy. The engine may have failed for a reason"
        )
        .ok();
        writeln!(
            out,
            "  other than page corruption (e.g. WAL replay, meta count mismatch)."
        )
        .ok();
        writeln!(
            out,
            "  Try: nexusdb-scanner --dir <PATH> export-table --table <table> --db <db> --format json"
        )
        .ok();
    } else {
        for (shard_id, db, table, root_vpid, _summary) in &bad_tree_roots {
            writeln!(
                out,
                "  Tree shard={} db={} table={} (root_vpid={}) has issues.",
                shard_id,
                db,
                table,
                format_vpid(*root_vpid, globals.hex_vpid)
            )
            .ok();
            writeln!(
                out,
                "    To export reachable data: nexusdb-scanner --dir {} export-table --table {} --db {} --format json > {}_{}.ndjson",
                globals.dir.display(), table, db, db, table
            ).ok();
            writeln!(
                out,
                "    To examine bad pages:  nexusdb-scanner --dir {} header -vpid <N> --neighbors",
                globals.dir.display()
            )
            .ok();
        }
    }
}

fn run_json<W: Write>(out: &mut W, per_shard: &[ShardReport]) {
    // Phase 1: table discovery
    let total_tables: usize = per_shard.iter().map(|(_, t, _)| t.len()).sum();
    let obj1 = JsonObject::new()
        .field("event", "rescue_phase1")
        .field("table_count", total_tables as u64);
    json_row(out, &obj1).ok();
    for (shard_id, tables, _) in per_shard {
        for (db, table, root_vpid) in tables {
            let obj = JsonObject::new()
                .field("event", "rescue_table")
                .field("shard", *shard_id as u64)
                .field("db", db.clone())
                .field("table", table.clone())
                .field("root_vpid", *root_vpid);
            json_row(out, &obj).ok();
        }
    }

    // Phase 2: verify each tree
    for (shard_id, tables, summaries) in per_shard {
        for ((db, table, root_vpid), summary) in tables.iter().zip(summaries) {
            let obj = JsonObject::new()
                .field("event", "rescue_verify")
                .field("shard", *shard_id as u64)
                .field("db", db.clone())
                .field("table", table.clone())
                .field("root_vpid", *root_vpid)
                .field("visited", summary.visited)
                .field("ok", summary.ok)
                .field("bad", summary.bad)
                .field("unread", summary.unread)
                .field("max_depth", summary.max_depth as u64)
                .field("cycle", summary.cycle);
            json_row(out, &obj).ok();
        }
    }
}

/// Discover all (db, table, root_vpid) triples.
pub(crate) fn discover_tables(
    shard: &dir::ShardDir,
    locate: &Locate,
) -> Vec<(String, String, u64)> {
    discover_tables_checked(shard, locate).0
}

/// Discover all (db, table, root_vpid) triples, plus whether the catalog could
/// be decoded completely.
///
/// A `TableDirectory` is a real btree: once it splits, its root is an internal
/// page. Reading only the root as a leaf used to drop every table of that db
/// silently, so every reachable leaf has to be visited.
///
/// `readable` is strict: it is true only when the MetaPage and every
/// table-directory page are structurally intact (valid magic, header fields,
/// checksum, item area matching `free_off`) and every child was visited.
/// Entries that still decode on a damaged page are returned anyway — rescue
/// should recover what it can, while callers that need an authoritative
/// catalog (e.g. validating an explicit merge scope) must not trust it.
pub(crate) fn discover_tables_checked(
    shard: &dir::ShardDir,
    locate: &Locate,
) -> (Vec<(String, String, u64)>, bool) {
    let mut out = Vec::new();
    let meta_vpid = match locate.resolve(0, crate::pid::Strategy::MateThenArithmetic) {
        Ok(c) => c,
        Err(_) => return (out, false),
    };
    let meta_buf = match page_io::read_page(shard, meta_vpid) {
        page_io::PageRead::Ok(b) => b,
        _ => return (out, false),
    };
    let meta_report = PageReport::decode(&meta_buf, 0);
    let mut readable = meta_report.magic_ok
        && meta_report.page_type == PageType::Leaf
        && meta_report.vpid_matches
        && meta_report.free_off_in_range
        && page::page_validate_checksum(&meta_buf).is_ok();
    let dbs = crate::meta::scan_meta_entries(&meta_buf);
    if dbs.error.is_some() || dbs.end != meta_report.free_off as usize {
        readable = false;
    }
    for db_entry in &dbs.entries {
        let (entries, complete) = scan_table_dir(shard, locate, db_entry.root_vpid);
        if !complete {
            readable = false;
        }
        for entry in entries {
            out.push((db_entry.name.clone(), entry.name, entry.root_vpid));
        }
    }
    (out, readable)
}

/// Walk one `TableDirectory` btree. Returns every decodable entry plus whether
/// the whole directory was structurally sound.
///
/// The root is an internal page once the directory outgrew one leaf, so every
/// reachable leaf has to be visited (the same walker backs `dbs` and `blame`).
pub(crate) fn scan_table_dir(
    shard: &dir::ShardDir,
    locate: &Locate,
    root_vpid: u64,
) -> (Vec<crate::meta::TableDirEntry>, bool) {
    let mut entries = Vec::new();
    let mut complete = true;
    let mut visited: BTreeSet<u64> = BTreeSet::new();
    let mut frontier = vec![root_vpid];

    while let Some(vpid) = frontier.pop() {
        if !visited.insert(vpid) {
            // A page reachable twice means a cycle or shared subtree; the
            // directory cannot be trusted to describe every table.
            complete = false;
            continue;
        }
        let coord = match locate.resolve(vpid, crate::pid::Strategy::MateThenArithmetic) {
            Ok(c) => c,
            Err(_) => {
                complete = false;
                continue;
            }
        };
        let buf = match page_io::read_page(shard, coord) {
            page_io::PageRead::Ok(b) => b,
            _ => {
                complete = false;
                continue;
            }
        };
        let report = PageReport::decode(&buf, vpid);
        if report.bad.is_some() || !report.magic_ok || page::page_validate_checksum(&buf).is_err() {
            complete = false;
        }
        // A bad magic byte makes the type byte untrustworthy; never follow
        // child pointers read out of such a page.
        if !report.magic_ok {
            continue;
        }
        match report.page_type {
            PageType::Leaf => {
                let decoded = crate::meta::scan_table_dir_entries(&buf);
                if decoded.error.is_some() || decoded.end != report.free_off as usize {
                    complete = false;
                }
                entries.extend(decoded.entries);
            }
            PageType::Internal => {
                let (children, ok) =
                    decode_internal_children(&buf, report.key_count, report.free_off as usize);
                if !ok {
                    complete = false;
                }
                frontier.extend(children);
            }
            _ => complete = false,
        }
    }
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    (entries, complete)
}

/// Decode every child pointer out of an internal page while checking that the
/// item chain is well formed. `internal_split` produces right pages that start
/// with a real separator instead of the empty sentinel, so both layouts are
/// accepted; `first_child` always comes from the header's vpid field.
fn decode_internal_children(buf: &[u8], key_count: u16, free_off: usize) -> (Vec<u64>, bool) {
    let mut children = Vec::new();
    let mut complete = true;
    let first_child = page::page_vpid(buf);
    if first_child == 0 {
        complete = false;
    } else {
        children.push(first_child);
    }

    let mut off = page::PAGE_HEADER_SIZE;
    let mut prev_key: Vec<u8> = Vec::new();
    let has_sentinel = match page::decode_item(buf, off, page::ItemKind::Internal) {
        Ok((item, _)) => match item.full_key(&prev_key) {
            Ok(full) => full.is_empty(),
            Err(_) => return (children, false),
        },
        Err(_) => return (children, false),
    };
    let total = key_count as usize + usize::from(has_sentinel);
    let mut count = 0usize;
    while count < total {
        match page::decode_item(buf, off, page::ItemKind::Internal) {
            Ok((item, n)) => {
                let Ok(full) = item.full_key(&prev_key) else {
                    complete = false;
                    break;
                };
                if count == 0 && has_sentinel {
                    if !full.is_empty() || item.child_vpid != 0 {
                        complete = false;
                    }
                } else if full.is_empty() || item.child_vpid == 0 {
                    complete = false;
                } else if count == 0 {
                    // No sentinel: item 0 repeats the header's first_child and
                    // is already in `children`.
                    if item.child_vpid != first_child {
                        complete = false;
                    }
                } else {
                    children.push(item.child_vpid);
                }
                prev_key = full;
                count += 1;
                off += n;
            }
            Err(_) => {
                complete = false;
                break;
            }
        }
    }
    if count != total || off != free_off {
        complete = false;
    }
    (children, complete)
}

#[cfg(test)]
#[path = "rescue_tests.rs"]
mod tests;
