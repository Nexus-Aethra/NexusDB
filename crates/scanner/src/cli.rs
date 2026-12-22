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

mod command;
mod globals;
#[cfg(test)]
mod tests;

pub use command::Command;
#[allow(unused_imports)]
pub use globals::{parse, Globals, Top};
