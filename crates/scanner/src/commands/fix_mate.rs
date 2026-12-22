//! `fix-mate` command: in-place repair of `page.mate` slots.
//!
//! This is the **only** scanner subcommand that writes to disk. It is invoked
//! explicitly with `--apply` (otherwise it runs in dry-run mode and only
//! reports what it would do).
//!
//! Two repair modes:
//!
//! 1. **Single slot**: `--vpid N --page-idx M [--file-id F] [--page-size BYTES] [--freed]`
//!    - Rewrite one slot to point at a known-good page. `--page-idx` is a
//!      file-wide page index and is split using the resolved physical page size.
//!    - Page size comes from dynamic slot flags or the target page header;
//!      `--page-size` is required when neither is reliable.
//!    - Use this when the user has inspected `map` and `scan` and identified
//!      exactly which slot is wrong and which page on disk contains the data.
//!
//! 2. **Auto sweep**: `--auto`
//!    - For each ALIVE slot whose `page_idx` resolves to a zero page, scan
//!      every other page in the block file looking for a page whose
//!      `stored_vpid` (page header offset 0x18) matches the claimed vpid.
//!    - If exactly one match is found, repoint the slot.
//!    - If zero matches, mark the slot FREED.
//!    - If multiple matches, leave alone and report (ambiguous).
//!
//! Safety:
//! - Every write goes through a `.bak` file first (timestamped).
//! - In dry-run mode (default), no bytes are written.
//! - The pre-write slot is read back and printed for the user to confirm.

mod auto;
mod backup;
mod model;
mod page_size;
mod run;
#[cfg(test)]
mod tests;

pub use run::run;
