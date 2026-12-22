// Scanner Tree 类型定义（从 tree.rs 拆出）。
use page::PageType;

use crate::page_decode::BadKind;
use crate::pid::DiskCoord;

#[derive(Debug, Clone)]
pub struct TreeNode {
    /// vpid of this page.
    pub vpid: u64,
    /// Resolved on-disk coordinate. May be `None` if arithmetic
    /// resolution could not place the page inside an observed block.
    pub coord: Option<DiskCoord>,
    /// Decoded kind (`Leaf`, `Internal`, `Overflow`...). For pages we
    /// could not even read, this is `None`.
    pub page_type: Option<PageType>,
    /// Per-page diagnostic from page_decode (magic / vpid / free_off
    /// checks). `None` when the page was both readable AND well-formed.
    pub bad: Option<NodeBad>,
}

/// Per-page diagnostic captured during walk traversal.
#[derive(Debug, Clone)]
pub struct NodeBad {
    pub kind: BadKind,
    pub reason: String,
}

/// Convert a `BadKind` value to a short stable string used by the
/// CLI/JSON output of `verify` and `rescue`.
pub fn bad_kind_name(kind: BadKind) -> &'static str {
    match kind {
        BadKind::BadMagic => "BadMagic",
        BadKind::VpidMismatch => "VpidMismatch",
        BadKind::FreeOffOutOfRange => "FreeOffOutOfRange",
        BadKind::DumpEmpty => "DumpEmpty",
        BadKind::Unreadable => "Unreadable",
    }
}

/// End-of-walk summary.
#[derive(Debug, Default, Clone)]
pub struct WalkSummary {
    /// Total pages visited (including ones we could not read).
    pub visited: u64,
    /// Pages read successfully.
    pub ok: u64,
    /// Pages read but with at least one structural concern (bad magic,
    /// wrong vpid, etc.). See [`crate::page_decode::BadKind`].
    pub bad: u64,
    /// Pages we could not read at all (block file missing, IO error).
    pub unread: u64,
    /// Number of BFS levels seen. A single-leaf tree has height 1.
    pub max_depth: u32,
    /// Traversal encountered a cycle (parent/child recursion): we cut it
    /// off. Almost always a sign of corruption.
    pub cycle: bool,
    /// ⭐ 审计 P2 (2026-10-17): strict 模式下撞到的第一个坏页/不可读页描述
    /// (遍历随即中止). tolerant 模式恒为 None.
    pub strict_hit: Option<String>,
}

/// Result of a BFS-with-trail search.
#[derive(Debug)]
pub struct BfsResult {
    /// The matching node, if any.
    pub matched: Option<TreeNode>,
    /// Path from root to the matched node (root first).
    pub trail: Vec<(u64, u32)>,
    /// Number of distinct pages visited during search.
    pub visited: u64,
}
