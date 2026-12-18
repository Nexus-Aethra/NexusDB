//! CLI: clap-based argument parsing for `nexusdb-scanner`.
//!
//! Three layers of args:
//! 1. **Global flags** that apply to *all* subcommands (e.g. `--dir`,
//!    `--tolerant`, `--json`, `--hex-vpid`).
//! 2. **Subcommand** name (required positional-like via clap derive).
//! 3. **Per-subcommand** args.
//!
//! `clap` does all of this for us. We split into `Args` (globals) and
//! `Command` (enum) so dispatch stays trivial in `main.rs`.
// `name` and `parse` are scaffolding: `name` is reserved for per-command
// help rendering, and `parse` is a future PR-friendly entry point alongside
// the current `clap::Parser` derive. (`is_strict` 已由 `--strict` 落地使用,
// 见 `Globals::strict_gate`.)
#[allow(dead_code)]
use clap::{Args, Parser, Subcommand};

use crate::output::OutputMode;

/// Top-level CLI: `nexusdb-scanner [...globals] <COMMAND> [args]`.
///
/// We use the `command` attribute on Parser so subcommands appear in help.
#[derive(Debug, Parser)]
#[command(
    name = "nexusdb-scanner",
    version,
    about = "Read-only offline scanner / data-rescue tool for NexusDB.",
    long_about = "Reads NexusDB data directories without booting the engine.\n\
                  Designed for the case where the engine refuses to open the directory\n\
                  and the user still needs to inspect or rescue the data."
)]
pub struct Top {
    #[command(flatten)]
    pub globals: Globals,

    #[command(subcommand)]
    pub command: Command,
}

/// Global flags shared by every subcommand.
///
/// `dir` is implemented as a non-`global` flatten member: clap forbids
/// combining `global = true` with required (clap issue tracked in DEBUG
/// asserts). flatten propagates the option to every subcommand anyway, so
/// the user-visible behaviour is identical to "global + required".
#[derive(Debug, Args, Clone)]
pub struct Globals {
    /// Data directory to scan.
    #[arg(long)]
    pub dir: std::path::PathBuf,

    /// Tolerant mode (default): never exit non-zero on bad pages.
    #[arg(long, global = true, default_value_t = true)]
    pub tolerant: bool,

    /// Strict mode: abort on the first bad page. CI use only.
    #[arg(long, global = true, conflicts_with = "tolerant")]
    pub strict: bool,

    /// Emit machine-readable JSON.
    #[arg(long, global = true)]
    pub json: bool,

    /// Parse and render vpid values as hex.
    #[arg(long, global = true)]
    pub hex_vpid: bool,

    /// Cap output rows (0 = unlimited).
    #[arg(long, global = true, default_value_t = 0u32)]
    pub limit: u32,

    /// Add N to every DiskCoord.file_id resolved by this scan.
    /// Use when page.mate was written with file_id=X but actual .block
    /// files on disk are numbered file_id=X+N (e.g. mate=0, disk=1).
    /// Value of 0 disables remapping.
    #[arg(long, global = true, default_value_t = 0u32, name = "N")]
    pub block_file_id_override: u32,

    /// Disable ANSI color (also auto-honoured when `NO_COLOR` is set).
    #[arg(long, global = true)]
    pub no_color: bool,
}

impl Globals {
    pub fn output_mode(&self) -> OutputMode {
        if self.json {
            OutputMode::Json
        } else {
            OutputMode::Human
        }
    }

    pub fn is_strict(&self) -> bool {
        self.strict
    }

    /// ⭐ 审计 P2 (2026-10-17): `--strict` 语义落地 (设计文档 §3.1:
    /// "abort on first bad page, CI only").
    ///
    /// 旧实现两个 flag 解析后从不读取 — `--strict` 是空操作. 各命令在观测到
    /// 坏页/不可读页时调这个闸门: tolerant (默认) 恒 Ok (继续扫, 退出码 0),
    /// strict → `Err(BadPage)` → main 以退出码 2 中止.
    pub fn strict_gate(&self, what: impl Into<String>) -> crate::error::Result<()> {
        if self.strict {
            Err(crate::error::ScannerError::BadPage(what.into()))
        } else {
            Ok(())
        }
    }
}

/// Every subcommand the scanner supports in PR1 + PR2.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// List tables (the `dbs` command from the design doc).
    Dbs,

    /// Decode the 40-byte header of a single page (the `header` command).
    Header {
        /// vpid to inspect.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        vpid: u64,

        /// Also read and report on the neighbouring vpids (N-1, N+1, and
        /// the first/last page of the same chunk). Useful for diagnosing
        /// whether a bad page is isolated or part of a wider corruption.
        #[arg(long)]
        neighbors: bool,
    },

    /// Full decode of a single page (the `vpid` command).
    Vpid {
        /// vpid to inspect.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        vpid: u64,

        /// Skip item-area decoding; only print header + footer.
        #[arg(long)]
        raw: bool,
    },

    /// Walk every page reachable from a btree root and report per-page status.
    Verify {
        /// Root vpid of the btree to walk.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        root: u64,
    },

    /// Diagnose a bad page's context within a tree.
    Blame {
        /// vpid of the suspected bad page.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        vpid: u64,

        /// Optional: if provided, search only within this tree.
        #[arg(short, long, value_parser = clap::value_parser!(u64).range(0..))]
        tree: Option<u64>,
    },

    /// One-click rescue: run dbs + verify every tree + blame every bad page,
    /// producing a unified diagnosis report.
    Rescue,

    /// Export every reachable (key, value) pair from a btree as a stream.
    Export {
        /// Root vpid of the btree to export.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        root: u64,

        /// Output format: "kv" (hex_key \t hex_value) or "json".
        #[arg(short, long, default_value = "kv")]
        format: String,

        /// Skip bad pages (default: true).
        #[arg(long, default_value_t = true)]
        skip_bad: bool,
    },

    /// List WAL segment files in the data directory.
    WalList,

    /// Decode WAL segment files byte-by-byte.
    WalDump {
        /// Sequence number of the segment to dump.
        #[arg(short, long, value_parser = clap::value_parser!(u64).range(0..))]
        seq: u64,

        /// Optional end sequence (inclusive).
        #[arg(short = 't', long)]
        to: Option<u64>,

        /// Max frames to decode.
        #[arg(short, long)]
        limit: Option<u64>,
    },

    /// Full rescue pipeline: export tree with optional WAL replay.
    Merge {
        /// Root vpid of the btree to export.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        root: u64,

        /// Output format: "kv" or "json".
        #[arg(short, long, default_value = "kv")]
        format: String,

        /// Include WAL replay on top of the page-pool export.
        #[arg(long)]
        include_wal: bool,
    },

    /// Dump the vpid → (file_id, chunk_idx, page_idx) mapping.
    Map {
        /// Only use page.mate entries; skip arithmetic fallback.
        #[arg(long)]
        from_mate_only: bool,
    },

    /// Find a specific key inside a btree and report its value.
    Lookup {
        /// Root vpid of the btree to search.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        tree: u64,

        /// Hex-encoded key to find.
        #[arg(short, long)]
        key: String,
    },

    /// Per-page range scan: list items whose keys fall within [start, end].
    Range {
        /// vpid of the page to scan.
        #[arg(value_parser = clap::value_parser!(u64).range(0..))]
        vpid: u64,

        /// Inclusive start key (hex). Empty = page start.
        #[arg(short, long)]
        start: Option<String>,

        /// Inclusive end key (hex). Empty = page end.
        #[arg(short = 'e', long)]
        end: Option<String>,
    },

    /// Brute-force scan of every page in every block file, deduplicating KV
    /// pairs by later-writes-wins and emitting in key order.
    ExportForce {
        /// Output format: "kv" or "json".
        #[arg(short, long, default_value = "kv")]
        format: String,
    },

    /// Repair specific slots in page.mate (the only scanner command that
    /// writes to disk). Refuses to write without `--apply`.
    FixMate {
        /// vpid whose slot should be rewritten.
        #[arg(short, long, value_parser = clap::value_parser!(u64).range(0..))]
        vpid: Option<u64>,

        /// File-wide page index for that slot. It is converted to
        /// `(chunk_idx, page_idx)` using the resolved physical page size.
        #[arg(short = 'p', long, value_parser = clap::value_parser!(u64).range(0..))]
        page_idx: Option<u64>,

        /// Physical page size in bytes: 4096, 8192, 16384, or 32768.
        /// Single-slot mode first infers this from dynamic slot flags, the
        /// target page header, or consistent block metadata; this flag is the
        /// fallback when none of those sources is reliable.
        #[arg(
            long,
            value_name = "BYTES",
            value_parser = parse_fix_mate_page_size
        )]
        page_size: Option<u32>,

        /// New file_id for that slot. Defaults to 1.
        #[arg(short = 'f', long)]
        file_id: Option<u32>,

        /// Mark the slot as FREED (0x08) instead of ALIVE.
        #[arg(long)]
        freed: bool,

        /// Scan every ALIVE slot and auto-repair: repoint to orphan copy if
        /// exactly one match exists, mark FREED if no copy exists, fix
        /// file_id=0 -> file_id=1 when the pointed page is alive. Mutually
        /// exclusive with --vpid / --page-idx / --page-size / --file-id / --freed.
        #[arg(
            long,
            conflicts_with_all = ["vpid", "page_idx", "page_size", "file_id", "freed"]
        )]
        auto: bool,

        /// Actually write the changes. Without this flag, the command runs in
        /// dry-run mode and only reports what it would do.
        #[arg(long)]
        apply: bool,

        /// ⭐ 审计 P2-新: 目标 shard id. page.mate 是 per-shard 的 — 多 shard
        /// 目录下必须显式指定修哪个, 不再默认 shard_0 (静默修错 shard).
        /// 单 shard 目录可省略.
        #[arg(short = 's', long)]
        shard: Option<u32>,
    },

    /// Decode all KV pairs into their original JSON form and write one
    /// `<table>.json` per table into `--out-dir`. Each row in a table file
    /// is a JSON object (decoded from the keyspace-encoded value's inner
    /// JSON, stripping the leading type byte).
    RescueJson {
        /// Directory to write `<table>.json` files into. Created if missing.
        #[arg(long)]
        out_dir: std::path::PathBuf,

        /// Emit one JSON object per line (ndjson) instead of a JSON array.
        #[arg(long)]
        ndjson: bool,
    },

    /// List every SegmentV2 segment file and its committed header.
    Segments,

    /// Dump records decoded from SegmentV2 segment files.
    SegmentDump {
        /// Only inspect this logical db.
        #[arg(long)]
        db: Option<String>,
        /// Only inspect this shard id.
        #[arg(long)]
        shard: Option<u32>,
        /// Only dump this segment id.
        #[arg(long)]
        segment: Option<u32>,
        /// Print the full payload hex instead of truncating to 64 bytes.
        #[arg(long)]
        full_hex: bool,
    },

    /// Verify SegmentV2 segment records, handle tables and value references.
    SegmentVerify {
        /// Only inspect this logical db.
        #[arg(long)]
        db: Option<String>,
        /// Only inspect this shard id.
        #[arg(long)]
        shard: Option<u32>,
    },

    /// Dump SegmentV2 handle table entries (data_id -> record location).
    HandleDump {
        /// Only inspect this logical db.
        #[arg(long)]
        db: Option<String>,
        /// Only inspect this shard id.
        #[arg(long)]
        shard: Option<u32>,
    },

    /// Export one table (legacy inline or segment_v2) across all shards.
    ExportTable {
        /// Table name to export.
        #[arg(long)]
        table: String,
        /// Only export from this logical db.
        #[arg(long)]
        db: Option<String>,
        /// Output format: "kv" or "json".
        #[arg(short, long, default_value = "kv")]
        format: String,
    },

    /// Migrate a legacy table to segment_v2 into a copy of the data
    /// directory (`--out-dir` must not exist).
    Migrate {
        /// Logical db name.
        #[arg(long)]
        db: String,
        /// Table name.
        #[arg(long)]
        table: String,
        /// Destination directory for the migrated copy.
        #[arg(long)]
        out_dir: std::path::PathBuf,
    },
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Command::Dbs => "dbs",
            Command::Header { .. } => "header",
            Command::Vpid { .. } => "vpid",
            Command::Verify { .. } => "verify",
            Command::Blame { .. } => "blame",
            Command::Rescue => "rescue",
            Command::Export { .. } => "export",
            Command::WalList => "wal-list",
            Command::WalDump { .. } => "wal-dump",
            Command::Merge { .. } => "merge",
            Command::Map { .. } => "map",
            Command::Lookup { .. } => "lookup",
            Command::Range { .. } => "range",
            Command::ExportForce { .. } => "export-force",
            Command::FixMate { .. } => "fix-mate",
            Command::RescueJson { .. } => "rescue-json",
            Command::Segments => "segments",
            Command::SegmentDump { .. } => "segment-dump",
            Command::SegmentVerify { .. } => "segment-verify",
            Command::HandleDump { .. } => "handle-dump",
            Command::ExportTable { .. } => "export-table",
            Command::Migrate { .. } => "migrate",
        }
    }
}

/// Parse argv into a `Top`. Exits the process on parse error.
pub fn parse() -> Top {
    Top::parse()
}

fn parse_fix_mate_page_size(value: &str) -> std::result::Result<u32, String> {
    match value.parse::<u32>() {
        Ok(4096 | 8192 | 16384 | 32768) => Ok(value.parse().unwrap()),
        _ => Err("page size must be one of 4096, 8192, 16384, 32768".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dbs_command() {
        let t = Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "dbs"]).unwrap();
        assert_eq!(t.globals.dir.to_string_lossy(), "E:/study");
        assert!(t.globals.tolerant);
        assert!(!t.globals.strict);
        assert_eq!(t.command.name(), "dbs");
    }

    #[test]
    fn parses_header_command_with_vpid() {
        let t =
            Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "header", "5"]).unwrap();
        assert_eq!(t.command.name(), "header");
        match t.command {
            Command::Header { vpid, neighbors } => {
                assert_eq!(vpid, 5);
                assert!(!neighbors);
            }
            _ => panic!("wrong command"),
        }
    }

    #[test]
    fn parses_vpid_command_with_raw_flag() {
        let t = Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "vpid", "5", "--raw"])
            .unwrap();
        match t.command {
            Command::Vpid { vpid, raw } => {
                assert_eq!(vpid, 5);
                assert!(raw);
            }
            _ => panic!("wrong command"),
        }
    }

    #[test]
    fn strict_and_tolerant_cannot_coexist() {
        let r = Top::try_parse_from([
            "nexusdb-scanner",
            "--dir",
            "E:/study",
            "--strict",
            "--tolerant",
            "dbs",
        ]);
        assert!(r.is_err(), "--strict should conflict with --tolerant");
    }

    /// ⭐ 审计 P2 (2026-10-17): `--strict` 不再是空操作 flag — 闸门在 strict 下
    /// 返回 Err (main → 退出码 2), tolerant (默认) 恒 Ok.
    #[test]
    fn strict_gate_only_fires_in_strict_mode() {
        let tol = Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "dbs"]).unwrap();
        assert!(
            tol.globals.strict_gate("bad page").is_ok(),
            "tolerant (默认) 不得因坏页失败"
        );
        let strict =
            Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "--strict", "dbs"])
                .unwrap();
        let err = strict
            .globals
            .strict_gate("vpid 1: BadMagic")
            .expect_err("strict 必须失败");
        assert!(
            err.to_string().contains("vpid 1: BadMagic"),
            "错误应带坏页详情: {err}"
        );
    }

    #[test]
    fn json_flag_sets_output_mode() {
        let t =
            Top::try_parse_from(["nexusdb-scanner", "--dir", "E:/study", "--json", "dbs"]).unwrap();
        assert_eq!(t.globals.output_mode(), OutputMode::Json);
    }

    #[test]
    fn parses_fix_mate_single_with_page_size() {
        let t = Top::try_parse_from([
            "nexusdb-scanner",
            "--dir",
            "E:/study",
            "fix-mate",
            "--vpid",
            "5",
            "--page-idx",
            "71",
            "--page-size",
            "8192",
        ])
        .unwrap();
        match t.command {
            Command::FixMate {
                vpid: Some(5),
                page_idx: Some(71),
                page_size: Some(8192),
                ..
            } => {}
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn fix_mate_auto_conflicts_with_page_size() {
        let r = Top::try_parse_from([
            "nexusdb-scanner",
            "--dir",
            "E:/study",
            "fix-mate",
            "--auto",
            "--page-size",
            "4096",
        ]);
        assert!(r.is_err(), "--auto must conflict with --page-size");
    }
}
