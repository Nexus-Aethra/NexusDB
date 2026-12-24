//! `dbs` command: list every (db_name, table_name, table_root_vpid) triple
//! discoverable from the directory layout.

use std::io::Write;

use crate::cli::Globals;
use crate::dir;
use crate::error::Result;
use crate::meta::{decode_meta_entries, DbEntry, TableDirEntry};
use crate::output::{
    format_vpid, human_header, human_row, human_summary, json_row, ColumnName, HumanRow, JsonObject,
};
use crate::page_decode::PageReport;
use crate::page_io;
use crate::pid::Locate;

/// (shard, 该 shard 的 (db, table, root_vpid) 列表).
type ShardTables<'a> = Vec<(&'a dir::ShardDir, Vec<(String, u16, TableDirEntry)>)>;

pub fn run<W: Write>(globals: &Globals, mut out: W) -> Result<u8> {
    let layout = dir::inspect(&globals.dir)?;

    if layout.shards.is_empty() {
        // No shard dir; only top-level WAL files. Still a valid layout
        // (compat: some older configs keep WAL here). Tell the user.
        writeln!(
            out,
            "(no shard directories; only top-level WAL files found)"
        )?;
        return Ok(0);
    }

    // ⭐ 审计 P2-新: 遍历全部 shard (旧实现只取 shards.first(), 多 shard
    // 目录下其余 shard 的表/数据对 scanner 完全不可见 — 救援只救 1/N).
    // 每个 shard 有独立 catalog 与 vpid 空间, 同一 (db, table) 在每个
    // shard 各有一行 (root_vpid 各异或相同, 由 shard 列区分).
    // (shard, tables) 成对收集 — emit 阶段复用同一 Locate (mate 10MB,
    // 逐行重开等于每行读一遍全表).
    let mut per_shard: ShardTables = Vec::new();
    for shard in &layout.shards {
        let locate = Locate::open_with_override(shard, globals.block_file_id_override)?;

        // 1. Read MetaPage at vpid 0 -- yields (db_name -> table_dir_root_vpid).
        let meta_table_dir = match locate.resolve(0, crate::pid::Strategy::MateThenArithmetic) {
            Ok(c) => match page_io::read_page(shard, c) {
                page_io::PageRead::Ok(buf) => Some(buf),
                _ => None,
            },
            Err(_) => None,
        };

        let dbs: Vec<DbEntry> = match meta_table_dir {
            Some(buf) => match decode_meta_entries(&buf) {
                Ok(v) => v,
                Err(e) => {
                    write_bad_meta_page(&mut out, globals, shard.id, 0, &e.to_string())?;
                    Vec::new()
                }
            },
            None => {
                write_bad_meta_page(&mut out, globals, shard.id, 0, "could not read vpid 0")?;
                Vec::new()
            }
        };

        // 2. For each db, walk its table_dir btree and list every table.
        //    The directory root becomes an internal page once it splits, so a
        //    single-leaf read would miss the tables in the right-half leaves.
        let mut tables: Vec<(String, u16, TableDirEntry)> = Vec::new(); // (db, db_page_size, entry)
        for db_entry in &dbs {
            let (entries, complete) =
                crate::commands::rescue::scan_table_dir(shard, &locate, db_entry.root_vpid);
            if !complete {
                write_bad_table_dir(
                    &mut out,
                    globals,
                    shard.id,
                    &db_entry.name,
                    db_entry.root_vpid,
                    "table directory tree is damaged or incomplete; listing decodable tables",
                )?;
            }
            for entry in entries {
                tables.push((db_entry.name.clone(), db_entry.page_size, entry));
            }
        }
        per_shard.push((shard, tables));
    }

    let total: usize = per_shard.iter().map(|(_, t)| t.len()).sum();

    // 3. Emit
    let summary = format!(
        "scanned {} shard(s); found {} table(s)",
        layout.shards.len(),
        total
    );

    match globals.output_mode() {
        crate::output::OutputMode::Human => {
            human_summary(&mut out, &summary)?;
            let columns: &[ColumnName] = &[
                "shard",
                "db_name",
                "table_name",
                "root_vpid",
                "root_type",
                "format",
                "db_page_size",
                "page_size",
            ];
            human_header(&mut out, columns)?;
            for (shard, tables) in &per_shard {
                let locate = Locate::open_with_override(shard, globals.block_file_id_override)?;
                for (db, db_page_size, entry) in tables {
                    let root_vpid = entry.root_vpid;
                    let coord =
                        locate.resolve(root_vpid, crate::pid::Strategy::MateThenArithmetic)?;
                    let report = match page_io::read_page(shard, coord) {
                        page_io::PageRead::Ok(buf) => Some(PageReport::decode(&buf, root_vpid)),
                        _ => None,
                    };
                    let root_type = report
                        .as_ref()
                        .map(|r| format!("{:?}", r.page_type))
                        .unwrap_or_else(|| "?".to_string());

                    let row = HumanRow::new()
                        .field(shard.id.to_string())
                        .field(db.clone())
                        .field(entry.name.clone())
                        .field(format_vpid(root_vpid, globals.hex_vpid))
                        .field(root_type)
                        .field(entry.format.as_str())
                        .field(db_page_size.to_string())
                        .field(entry.page_size.to_string());
                    human_row(&mut out, &row)?;
                }
            }
        }
        crate::output::OutputMode::Json => {
            for (shard, tables) in &per_shard {
                let locate = Locate::open_with_override(shard, globals.block_file_id_override)?;
                for (db, db_page_size, entry) in tables {
                    let root_vpid = entry.root_vpid;
                    let coord =
                        locate.resolve(root_vpid, crate::pid::Strategy::MateThenArithmetic)?;
                    let report = match page_io::read_page(shard, coord) {
                        page_io::PageRead::Ok(buf) => Some(PageReport::decode(&buf, root_vpid)),
                        _ => None,
                    };
                    let obj = JsonObject::new()
                        .field("shard", shard.id as u64)
                        .field("db_name", db.clone())
                        .field("table_name", entry.name.clone())
                        .field("root_vpid", root_vpid)
                        .field(
                            "root_type",
                            report
                                .as_ref()
                                .map(|r| format!("{:?}", r.page_type))
                                .unwrap_or_else(|| "?".to_string()),
                        )
                        .field("format", entry.format.as_str())
                        .field("db_page_size", *db_page_size as u64)
                        .field("page_size", entry.page_size as u64);
                    json_row(&mut out, &obj)?;
                }
            }
        }
    }

    Ok(0)
}

fn write_bad_meta_page<W: Write>(
    out: &mut W,
    globals: &Globals,
    shard_id: u32,
    vpid: u64,
    reason: &str,
) -> Result<()> {
    match globals.output_mode() {
        crate::output::OutputMode::Human => {
            let row = HumanRow::new()
                .field(format!("shard={shard_id}"))
                .field(format!(
                    "[BAD-PAGE] vpid={}",
                    format_vpid(vpid, globals.hex_vpid)
                ))
                .field(reason);
            human_row(out, &row)?;
        }
        crate::output::OutputMode::Json => {
            let obj = JsonObject::new()
                .field("shard", shard_id as u64)
                .field("bad", true)
                .field("kind", "meta_page")
                .field("vpid", vpid)
                .field("reason", reason);
            json_row(out, &obj)?;
        }
    }
    Ok(())
}

fn write_bad_table_dir<W: Write>(
    out: &mut W,
    globals: &Globals,
    shard_id: u32,
    db: &str,
    vpid: u64,
    reason: &str,
) -> Result<()> {
    match globals.output_mode() {
        crate::output::OutputMode::Human => {
            let row = HumanRow::new()
                .field(format!("shard={shard_id}"))
                .field(format!(
                    "[BAD-PAGE] db={} vpid={}",
                    db,
                    format_vpid(vpid, globals.hex_vpid)
                ))
                .field(reason);
            human_row(out, &row)?;
        }
        crate::output::OutputMode::Json => {
            let obj = JsonObject::new()
                .field("shard", shard_id as u64)
                .field("bad", true)
                .field("kind", "table_dir")
                .field("db_name", db)
                .field("vpid", vpid)
                .field("reason", reason);
            json_row(out, &obj)?;
        }
    }
    Ok(())
}
