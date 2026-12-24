//! NexusDBScanner — read-only offline scanner / repair tool.
//!
//! See `crates/scanner/docs/DESIGN.md` for the architecture, CLI surface, and
//! the cross-platform invariants this crate commits to.
//!
//! Dead-code suppression is enabled crate-wide for PR1: most of the
//! PR2/3/5 surface (`map`, `walk`, `range`, `lookup`, `verify`, `export`,
//! `wal ...`, `merge`) is pre-declared so this PR's diff stays small.
//! Strip the attribute after PR5 lands.
#![allow(dead_code)]
//!
//! Invariants enforced at this layer:
//! - Never writes to disk. `--write` would have to be opt-in and is not yet
//!   wired.
//! - Never opens the storage engine. Page parsing is done through the
//!   pure-functional `page` crate on a `&[u8]` slice per page.
//! - Never uses async runtimes, OS-specific syscalls, or platform-conditional
//!   code paths. Behaviour is identical on Windows, Linux, and macOS.

mod cli;
mod commands;
mod dir;
mod error;
mod meta;
mod output;
mod page_decode;
mod page_io;
mod pid;
mod segment;
mod tree;
mod wal;

use std::io::{self, Write};
use std::process::ExitCode;

use clap::Parser;

use crate::cli::{Command, Top};
use crate::error::Result;

fn main() -> ExitCode {
    // `NO_COLOR=1` is honoured automatically by clap for help formatting;
    // we also accept it on the *output* side for our own colour decisions.
    let top = Top::parse();
    let globals = &top.globals;
    let stdout = io::stdout();
    let mut out = stdout.lock();

    let cmd_result: Result<u8> = match top.command {
        Command::Dbs => commands::dbs::run(globals, &mut out),
        Command::Header { vpid, neighbors } => {
            commands::header::run(globals, vpid, neighbors, &mut out)
        }
        Command::Vpid { vpid, raw } => commands::vpid::run(globals, vpid, raw, &mut out),
        Command::Verify { root } => commands::verify::run(globals, root, &mut out),
        Command::Blame { vpid, tree } => commands::blame::run(globals, vpid, tree, &mut out),
        Command::Rescue => commands::rescue::run(globals, &mut out),
        Command::Export {
            root,
            format,
            skip_bad,
        } => {
            let fmt = crate::commands::export::ExportFormat::from_str(&format)
                .unwrap_or(crate::commands::export::ExportFormat::Kv);
            commands::export::run(globals, root, fmt, skip_bad, &mut out)
        }
        Command::WalList => commands::wal_list::run(globals, &mut out),
        Command::WalDump { seq, to } => {
            let limit = if globals.limit == 0 {
                None
            } else {
                Some(globals.limit as u64)
            };
            commands::wal_dump::run(globals, seq, to, limit, &mut out)
        }
        Command::Merge {
            root,
            format,
            include_wal,
            db,
            table,
        } => {
            let fmt = crate::commands::merge::MergeFormat::from_str(&format)
                .unwrap_or(crate::commands::merge::MergeFormat::Kv);
            commands::merge::run(globals, root, fmt, include_wal, db, table, &mut out)
        }
        Command::Map { from_mate_only } => commands::map::run(globals, from_mate_only, &mut out),
        Command::Lookup { tree, key } => commands::lookup::run(globals, tree, &key, &mut out),
        Command::Range { vpid, start, end } => {
            commands::range::run(globals, vpid, start, end, &mut out)
        }
        Command::ExportForce { format } => {
            let fmt = crate::commands::export_force::ExportForceFormat::from_str(&format)
                .unwrap_or(crate::commands::export_force::ExportForceFormat::Kv);
            commands::export_force::run(globals, fmt, &mut out)
        }
        Command::FixMate {
            vpid,
            page_idx,
            page_size,
            file_id,
            freed,
            auto,
            apply,
            shard,
        } => commands::fix_mate::run(
            globals, vpid, page_idx, page_size, file_id, freed, auto, apply, shard, &mut out,
        ),
        Command::RescueJson { out_dir, ndjson } => {
            commands::rescue_json::run(globals, &out_dir, ndjson)
        }
        Command::Segments => commands::segment_tools::segments_run(globals, &mut out),
        Command::SegmentDump {
            db,
            shard,
            segment,
            full_hex,
        } => {
            let limit = if globals.limit == 0 {
                None
            } else {
                Some(globals.limit as u64)
            };
            commands::segment_tools::segment_dump_run(
                globals, db, shard, segment, limit, full_hex, &mut out,
            )
        }
        Command::SegmentVerify { db, shard } => {
            commands::segment_tools::segment_verify_run(globals, db, shard, &mut out)
        }
        Command::HandleDump { db, shard } => {
            let limit = if globals.limit == 0 {
                None
            } else {
                Some(globals.limit as u64)
            };
            commands::segment_tools::handle_dump_run(globals, db, shard, limit, &mut out)
        }
        Command::ExportTable { table, db, format } => {
            let fmt = crate::commands::export::ExportFormat::from_str(&format)
                .unwrap_or(crate::commands::export::ExportFormat::Kv);
            commands::segment_tools::export_table_run(globals, &table, db, fmt, &mut out)
        }
    };

    match cmd_result {
        Ok(exit) => {
            if exit == 0 {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(exit)
            }
        }
        Err(e) => {
            // Errors here are *catastrophic* (couldn't even read the
            // directory). Tolerant per-page errors are handled inside each
            // command and never reach `main`.
            let _ = writeln!(io::stderr(), "nexusdb-scanner: fatal: {e}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod smoke_tests {
    use super::*;

    #[test]
    fn cli_parses_minimal_invocation() {
        // Just confirm parse() succeeds on a valid argv.
        let r = Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "dbs"]);
        assert!(r.is_ok(), "minimal dbs invocation should parse");
    }
}
