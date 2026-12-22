use clap::{Args, Parser};

use crate::output::OutputMode;

use super::command::Command;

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

/// Parse argv into a `Top`. Exits the process on parse error.
pub fn parse() -> Top {
    Top::parse()
}
