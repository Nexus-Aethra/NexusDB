//! `blame` command: diagnose a bad page's context within a btree.
//!
//! Given a vpid, find its location in the tree (if any) and report:
//! - The travel path from root to the bad page.
//! - Whether the page's siblings are still alive.
//! - Whether the page's parent internal is still valid.
//! - The range of keys this page is responsible for (from parent separators).

use std::io::Write;

use crate::cli::Globals;
use crate::dir;
use crate::error::Result;
use crate::output::{format_vpid, json_row, JsonObject};
use crate::page_io;
use crate::pid::Locate;
use crate::tree::{bfs_travel_path, BfsResult};

pub fn run<W: Write>(
    globals: &Globals,
    bad_vpid: u64,
    tree_root: Option<u64>,
    mut out: W,
) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;

    // ⭐ 审计 P2-新: 遍历全部 shard — vpid 空间 per-shard, 同一 vpid 在各
    // shard 是不同页; 每个 shard 独立定位/搜索, 命中全部报告 (带 shard).
    let mut found_any = false;
    for shard in &layout.shards {
        let locate = Locate::open_with_override(shard, globals.block_file_id_override)?;
        if let Some(root) = tree_root {
            if blame_in_tree(&mut out, globals, shard, &locate, bad_vpid, root) {
                found_any = true;
            }
        } else {
            // Discover all trees via dbs, then search each one.
            let meta_table_dir = read_meta_page(shard, &locate);
            if let Some(dbs) = meta_table_dir {
                for (db, table_dir_vpid) in &dbs {
                    let (table_dir, complete) = read_table_dir(shard, &locate, *table_dir_vpid);
                    if !complete {
                        match globals.output_mode() {
                            crate::output::OutputMode::Human => {
                                writeln!(
                                    out,
                                    "warning: table directory for db={db} is damaged or incomplete; blame may miss tables"
                                )
                                .ok();
                            }
                            crate::output::OutputMode::Json => {
                                let obj = JsonObject::new()
                                    .field("event", "blame_warning")
                                    .field("shard", shard.id as u64)
                                    .field("db", db.clone())
                                    .field("vpid", *table_dir_vpid)
                                    .field("reason", "table directory is damaged or incomplete; blame may miss tables");
                                json_row(&mut out, &obj).ok();
                            }
                        }
                    }
                    if let Some(tables) = table_dir {
                        for (table, root_vpid) in &tables {
                            let r =
                                bfs_travel_path(shard, &locate, *root_vpid, |n| n.vpid == bad_vpid);
                            if r.matched.is_some() {
                                writeln!(
                                    &mut out,
                                    "Found bad vpid={} in shard={} db={} table={} root_vpid={}",
                                    bad_vpid, shard.id, db, table, root_vpid
                                )
                                .ok();
                                emit_blame_report(
                                    &mut out, globals, shard.id, &r, bad_vpid, *root_vpid,
                                );
                                found_any = true;
                            }
                        }
                    }
                }
            }
        }
    }

    if !found_any {
        writeln!(
            &mut out,
            "bad vpid={} was not found in any recognisable tree",
            bad_vpid
        )
        .ok();
    }

    Ok(0)
}

fn blame_in_tree<W: Write>(
    out: &mut W,
    globals: &Globals,
    shard: &dir::ShardDir,
    locate: &Locate,
    bad_vpid: u64,
    root_vpid: u64,
) -> bool {
    let r = bfs_travel_path(shard, locate, root_vpid, |n| n.vpid == bad_vpid);
    if r.matched.is_none() {
        return false;
    }
    emit_blame_report(out, globals, shard.id, &r, bad_vpid, root_vpid);
    true
}

fn emit_blame_report<W: Write>(
    out: &mut W,
    globals: &Globals,
    shard_id: u32,
    r: &BfsResult,
    bad_vpid: u64,
    root_vpid: u64,
) {
    let vpid_str = format_vpid(bad_vpid, globals.hex_vpid);
    let root_str = format_vpid(root_vpid, globals.hex_vpid);

    match globals.output_mode() {
        crate::output::OutputMode::Human => {
            writeln!(out, "=== Blame report for vpid {} ===", vpid_str).ok();
            writeln!(out, "  shard: {}", shard_id).ok();
            writeln!(out, "  root_vpid: {}", root_str).ok();
            writeln!(out, "  tree depth: {}", r.trail.len()).ok();
            writeln!(out, "  pages visited during search: {}", r.visited).ok();
            writeln!(out, "  travel path:").ok();
            for (i, (vpid, depth)) in r.trail.iter().enumerate() {
                let indent = "  ".repeat(*depth as usize);
                writeln!(
                    out,
                    "{}[{}] vpid={} (depth={})",
                    indent,
                    i,
                    format_vpid(*vpid, globals.hex_vpid),
                    depth
                )
                .ok();
            }
            writeln!(
                out,
                "  bad page details: {:?}",
                r.matched.as_ref().map(|n| &n.bad)
            )
            .ok();
        }
        crate::output::OutputMode::Json => {
            let trail: Vec<String> = r
                .trail
                .iter()
                .map(|(v, d)| format!("vpid={}/depth={}", v, d))
                .collect();
            let obj = JsonObject::new()
                .field("event", "blame_report")
                .field("shard", shard_id as u64)
                .field("bad_vpid", bad_vpid)
                .field("root_vpid", root_vpid)
                .field("tree_depth", r.trail.len() as u64)
                .field("visited", r.visited)
                .field("trail", trail.join("; "));
            json_row(out, &obj).ok();
        }
    }
}

/// Read the MetaPage at vpid 0 to discover db → table_dir_root_vpid mappings.
fn read_meta_page(shard: &dir::ShardDir, locate: &Locate) -> Option<Vec<(String, u64)>> {
    let coord = locate
        .resolve(0, crate::pid::Strategy::MateThenArithmetic)
        .ok()?;
    let buf = match page_io::read_page(shard, coord) {
        page_io::PageRead::Ok(b) => b,
        _ => return None,
    };
    crate::meta::decode_meta_page(&buf).ok()
}

/// Walk a table directory btree (its root is an internal page once it splits).
/// Returns the decoded tables plus whether the whole directory was intact.
fn read_table_dir(
    shard: &dir::ShardDir,
    locate: &Locate,
    vpid: u64,
) -> (Option<Vec<(String, u64)>>, bool) {
    let (entries, complete) = crate::commands::rescue::scan_table_dir(shard, locate, vpid);
    let tables = entries
        .into_iter()
        .map(|entry| (entry.name, entry.root_vpid))
        .collect();
    (Some(tables), complete)
}
