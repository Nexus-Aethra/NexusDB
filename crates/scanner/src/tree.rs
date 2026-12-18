//! Read-only btree traversal.
//!
//! The scanner never mutates a tree; it walks one starting from a given
//! `root_vpid` and yields every `TreeNode` it visits to a caller-supplied
//! closure. The traversal stops on per-page errors (recorded in the
//! returned summary) but does **not** unwind; the caller's job is to
//! decide whether enough pages were reachable to keep walking.
//!
//! Two complementary shapes:
//!
//! - [`walk_tree`] — a breadth-first traversal that visits every page
//!   reachable from `root_vpid`. Children are read by enumerating items
//!   out of internal pages, not by key-routing, so we are robust to
//!   separator corruption and to pages whose `internal_child` decisions
//!   would mislead a "travel to leaf" path.
//!
//! - [`walk_tree_in_order`] — a key-order (in-order) traversal that
//!   visits every leaf page and yields (full_key, value) pairs in BTree
//!   order. Used by `export` to produce a sorted dump.
//!
//! - [`bfs_travel_path`] — a path-targeted search that returns the
//!   breadcrumb trail from the root down to the first page whose contents
//!   match a predicate. Used by `blame` to point at a specific bad page.
//!
//! Both functions depend only on the pure-functional `page` crate and
//! `crate::page_io`; no engine runtime, no async.
//!
//! ## Cross-platform
//!
//! All disk I/O goes through `std::fs` via [`crate::page_io`]. No
//! platform-specific syscalls.

use std::collections::BTreeSet;

use page::{decode_item, page_vpid, PageType};

use crate::dir::ShardDir;
use crate::page_decode::BadKind;
use crate::page_io;
#[cfg(test)]
use crate::page_io::PAGE_SIZE;
use crate::pid::{DiskCoord, Locate};

/// One page visit during a tree walk.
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

/// Walk the btree rooted at `root_vpid` and call `on_node` once per page
/// visited. Traversal is breadth-first; children are discovered by reading
/// items out of internal pages.
pub fn walk_tree<F>(
    shard: &ShardDir,
    locate: &Locate,
    root_vpid: u64,
    strict: bool,
    mut on_node: F,
) -> WalkSummary
where
    F: FnMut(&TreeNode),
{
    let mut summary = WalkSummary::default();
    let mut visited: BTreeSet<u64> = BTreeSet::new();
    let mut frontier: Vec<(u64, u32)> = vec![(root_vpid, 1)];
    let mut depth_seen: u32 = 0;

    while let Some((vpid, depth)) = frontier.pop() {
        if !visited.insert(vpid) {
            summary.cycle = true;
            continue;
        }
        if depth > depth_seen {
            depth_seen = depth;
        }

        let node = read_node(shard, locate, vpid);
        // Update summary BEFORE invoking the closure so callers see the
        // tally in real time if they want.
        summary.visited += 1;
        let node_bad = match (&node.page_type, &node.bad) {
            (Some(_), None) => {
                summary.ok += 1;
                None
            }
            (Some(_), Some(b)) => {
                summary.bad += 1;
                Some(format!(
                    "vpid {}: {} ({})",
                    vpid,
                    bad_kind_name(b.kind),
                    b.reason
                ))
            }
            (None, _) => {
                summary.unread += 1;
                Some(format!("vpid {vpid}: unreadable"))
            }
        };
        // ⭐ 审计 P2 (2026-10-17): strict → 第一个坏页即中止 (设计文档 §3.1)
        if strict {
            if let Some(hit) = node_bad {
                summary.strict_hit = Some(hit);
                break;
            }
        }
        on_node(&node);

        // Only descend into children when the page is a well-formed
        // internal. A leaf ends the frontier.
        if matches!(node.page_type, Some(PageType::Internal)) && node.bad.is_none() {
            if let Some(buf) = read_buf(shard, locate, vpid) {
                for child in iter_internal_children(&buf) {
                    frontier.push((child, depth + 1));
                }
            }
        }
    }

    summary.max_depth = depth_seen.max(summary.max_depth);
    summary
}

/// Key-order (in-order) traversal of a btree rooted at `root_vpid`.
///
/// For each leaf page, enumerates every item (skipping the sentinel) and
/// calls `on_entry` with `(full_key, value)`. Internal pages are descended
/// recursively in separator order, so the output is in BTree key order.
///
/// Bad pages are skipped with a `[BAD-PAGE]` note recorded in the returned
/// `WalkSummary` (the `bad` counter increases). The traversal continues
/// past bad pages when possible (tolerant mode).
pub fn walk_tree_in_order<F>(
    shard: &ShardDir,
    locate: &Locate,
    root_vpid: u64,
    strict: bool,
    mut on_entry: F,
) -> WalkSummary
where
    F: FnMut(&[u8], &[u8]),
{
    let mut summary = WalkSummary::default();
    do_in_order(
        shard,
        locate,
        root_vpid,
        strict,
        &mut on_entry,
        &mut summary,
    );
    summary
}

fn do_in_order<F>(
    shard: &ShardDir,
    locate: &Locate,
    vpid: u64,
    strict: bool,
    on_entry: &mut F,
    summary: &mut WalkSummary,
) where
    F: FnMut(&[u8], &[u8]),
{
    summary.visited += 1;
    let coord = match locate.resolve(vpid, crate::pid::Strategy::MateThenArithmetic) {
        Ok(c) => c,
        Err(_) => {
            summary.unread += 1;
            // ⭐ 审计 P2 (2026-10-17): strict → 记第一个坏点并整体中止
            if strict && summary.strict_hit.is_none() {
                summary.strict_hit = Some(format!("vpid {vpid}: cannot be located on disk"));
            }
            return;
        }
    };
    let buf = match page_io::read_page(shard, coord) {
        page_io::PageRead::Ok(b) => b,
        _ => {
            summary.unread += 1;
            if strict && summary.strict_hit.is_none() {
                summary.strict_hit = Some(format!("vpid {vpid}: unreadable"));
            }
            return;
        }
    };
    let page_bytes: &[u8] = &buf;
    let pt = page::page_type(page_bytes);
    match pt {
        PageType::Leaf => {
            // Enumerate all items, skip sentinel (item 0), yield (key, value).
            let free_off = page::page_free_off(page_bytes) as usize;
            let mut off = page::PAGE_HEADER_SIZE;
            let mut prev_key: Vec<u8> = Vec::new();
            let mut count = 0u16;
            while off < free_off {
                match page::decode_item(page_bytes, off, page::ItemKind::Leaf) {
                    Ok((item, n)) => {
                        // ⭐ 损坏 item (shared 越界): 记 bad 并停止, 不静默错 key
                        let Ok(full) = item.full_key(&prev_key) else {
                            summary.bad += 1;
                            if strict && summary.strict_hit.is_none() {
                                summary.strict_hit =
                                    Some(format!("vpid {vpid}: corrupt leaf item (shared prefix)"));
                            }
                            break;
                        };
                        if count > 0 && !full.is_empty() {
                            on_entry(&full, item.value);
                            summary.ok += 1;
                        }
                        prev_key = full;
                        count += 1;
                        off += n;
                    }
                    Err(_) => {
                        summary.bad += 1;
                        if strict && summary.strict_hit.is_none() {
                            summary.strict_hit =
                                Some(format!("vpid {vpid}: undecodable leaf item"));
                        }
                        break;
                    }
                }
            }
        }
        PageType::Internal => {
            // ⭐ 2026-10-17 (审计新 P1-19): 先递归最左子树 — first_child
            // 在页头 vpid, 旧实现漏掉它导致 export 丢失每个 internal 页
            // 左子树的全部数据.
            let first_child = page_vpid(page_bytes);
            if first_child != 0 && first_child != vpid {
                do_in_order(shard, locate, first_child, strict, on_entry, summary);
                if summary.strict_hit.is_some() {
                    return; // strict 中止: 不再继续本层
                }
            }
            // Enumerate all children in order, recurse.
            let free_off = page::page_free_off(page_bytes) as usize;
            let mut off = page::PAGE_HEADER_SIZE;
            let mut prev_key: Vec<u8> = Vec::new();
            while off < free_off {
                match page::decode_item(page_bytes, off, page::ItemKind::Internal) {
                    Ok((item, n)) => {
                        // ⭐ 损坏 item (shared 越界): 记 bad 并停止
                        let Ok(full) = item.full_key(&prev_key) else {
                            summary.bad += 1;
                            if strict && summary.strict_hit.is_none() {
                                summary.strict_hit = Some(format!(
                                    "vpid {vpid}: corrupt internal item (shared prefix)"
                                ));
                            }
                            break;
                        };
                        // The sentinel (item 0) has empty key, but its
                        // child_vpid is the first child. Every other item
                        // has a separator key and its child_vpid is the
                        // child for keys >= that separator.
                        if item.child_vpid != 0 && item.child_vpid != vpid {
                            do_in_order(shard, locate, item.child_vpid, strict, on_entry, summary);
                            if summary.strict_hit.is_some() {
                                return; // strict 中止
                            }
                        }
                        prev_key = full;
                        off += n;
                    }
                    Err(_) => {
                        summary.bad += 1;
                        if strict && summary.strict_hit.is_none() {
                            summary.strict_hit =
                                Some(format!("vpid {vpid}: undecodable internal item"));
                        }
                        break;
                    }
                }
            }
        }
        other => {
            // Meta / Overflow / OverflowIndex: not a btree node, skip.
            summary.bad += 1;
            if strict && summary.strict_hit.is_none() {
                summary.strict_hit = Some(format!("vpid {vpid}: not a btree node ({other:?})"));
            }
            let _ = other;
        }
    }
}

/// Walk from `root_vpid` to the first page that satisfies `matches`,
/// returning the trail of (vpid, depth) pairs. If the tree ends without
/// a match, returns what was visited up to that point plus a note.
pub fn bfs_travel_path<F>(
    shard: &ShardDir,
    locate: &Locate,
    root_vpid: u64,
    matches: F,
) -> BfsResult
where
    F: Fn(&TreeNode) -> bool,
{
    let mut path: Vec<(u64, u32)> = Vec::new();
    let mut visited: BTreeSet<u64> = BTreeSet::new();
    let mut frontier: Vec<Vec<(u64, u32)>> = vec![vec![(root_vpid, 1)]];

    while let Some(trail) = frontier.pop() {
        let (vpid, depth) = match trail.last() {
            Some(p) => *p,
            None => continue,
        };
        if !visited.insert(vpid) {
            continue;
        }

        let node = read_node(shard, locate, vpid);
        if matches(&node) {
            path = trail;
            return BfsResult {
                matched: Some(node),
                trail: path,
                visited: visited.len() as u64,
            };
        }

        if matches!(node.page_type, Some(PageType::Internal)) && node.bad.is_none() {
            if let Some(buf) = read_buf(shard, locate, vpid) {
                for child in iter_internal_children(&buf) {
                    let mut next = trail.clone();
                    next.push((child, depth + 1));
                    frontier.push(next);
                }
            }
        }
    }

    BfsResult {
        matched: None,
        trail: path,
        visited: visited.len() as u64,
    }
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

/// Read one page and turn it into a [`TreeNode`]; structural integrity
/// is reported via `node.bad` rather than as an error.
fn read_node(shard: &ShardDir, locate: &Locate, vpid: u64) -> TreeNode {
    let coord = locate
        .resolve(vpid, crate::pid::Strategy::MateThenArithmetic)
        .ok();
    let coord_for_read = match coord {
        Some(c) => c,
        None => DiskCoord::from_vpid_arithmetic(vpid),
    };
    match page_io::read_page(shard, coord_for_read) {
        page_io::PageRead::Ok(buf) => {
            let report = crate::page_decode::PageReport::decode(&buf, vpid);
            TreeNode {
                vpid,
                coord,
                page_type: Some(report.page_type),
                bad: report.bad.map(|b| NodeBad {
                    kind: b.kind,
                    reason: b.detail,
                }),
            }
        }
        other => TreeNode {
            vpid,
            coord,
            page_type: None,
            bad: Some(NodeBad {
                kind: BadKind::VpidMismatch, // closest category for "unreadable"
                reason: page_read_reason(&other),
            }),
        },
    }
}

fn read_buf(shard: &ShardDir, locate: &Locate, vpid: u64) -> Option<Box<[u8]>> {
    let coord = locate
        .resolve(vpid, crate::pid::Strategy::MateThenArithmetic)
        .ok()?;
    match page_io::read_page(shard, coord) {
        page_io::PageRead::Ok(b) => Some(b),
        _ => None,
    }
}

fn page_read_reason(r: &page_io::PageRead) -> String {
    match r {
        page_io::PageRead::BlockFileMissing { file_id } => {
            format!("block file {file_id}.block missing")
        }
        page_io::PageRead::BlockFileTruncated { file_id, size, .. } => {
            format!("block {file_id} truncated (size={size})")
        }
        page_io::PageRead::IoError { source, .. } => format!("io error: {source}"),
        page_io::PageRead::Ok(_) => "ok".into(),
    }
}

/// Enumerate every child_vpid out of an internal page, in insertion order,
/// skipping the sentinel at offset 0.
fn iter_internal_children(buf: &[u8]) -> Vec<u64> {
    let mut out = Vec::new();
    // ⭐ 2026-10-17 (审计新 P1-19): internal 页的最左子树 (keys < 首个
    // separator) 的 child 存在**页头 vpid 字段**, 不在任何 item 里
    // (哨兵 item 的 child_vpid 恒为 0). 旧实现只收集 item 的 child_vpid,
    // 每个 internal 页漏掉整个左子树 — export/walk 数据不完整.
    let first_child = page_vpid(buf);
    if first_child != 0 {
        out.push(first_child);
    }
    let free_off = page::page_free_off(buf) as usize;
    let mut off = page::PAGE_HEADER_SIZE;
    let mut prev_key: Vec<u8> = Vec::new();
    let mut count = 0u16;

    while off < free_off {
        match decode_item(buf, off, page::ItemKind::Internal) {
            Ok((item, n)) => {
                // ⭐ 损坏 item (shared 越界): 停止收集, 不静默错 key
                let Ok(full) = item.full_key(&prev_key) else {
                    break;
                };
                if count > 0 && !full.is_empty() {
                    out.push(item.child_vpid);
                }
                prev_key = full;
                count += 1;
                off += n;
            }
            Err(_) => break,
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    /// Build a minimal block_dir + shard in a given temp directory.
    /// Returns `(ShardDir, TempDir)` so the tempdir stays alive for the
    /// caller's lifetime — dropping it early would delete the files.
    fn synth_test_shard(dir: &tempfile::TempDir) -> ShardDir {
        let shard_dir: PathBuf = dir.path().join("shard_0");
        let block_path = shard_dir.join("000000.block");
        let mate_path = shard_dir.join("page.mate");
        let shard_path: PathBuf = shard_dir.clone();
        std::fs::create_dir_all(&shard_dir).unwrap();
        let mut block = vec![0u8; PAGE_SIZE * 2];
        let mut root = page::leaf_new();
        page::page_set_vpid(&mut root, 0);
        block[..PAGE_SIZE].copy_from_slice(&root);
        let mut child = page::leaf_new();
        page::page_set_vpid(&mut child, 1);
        block[PAGE_SIZE..].copy_from_slice(&child);
        std::fs::write(&block_path, &block).unwrap();
        std::fs::write(&mate_path, vec![0u8; 1024 * 1024]).unwrap();

        ShardDir {
            id: 0,
            path: shard_path,
            block_files: vec![crate::dir::BlockFile {
                file_id: 0,
                path: block_path,
                size_bytes: (PAGE_SIZE * 2) as u64,
            }],
            page_mate: Some(mate_path),
            pid_state: None,
            wal_segments: Vec::new(),
        }
    }

    #[test]
    fn walk_single_leaf_returns_one_node() {
        let dir = tempfile::tempdir().unwrap();
        let shard = synth_test_shard(&dir);
        let locate = Locate::open(&shard).unwrap();
        let mut seen = Vec::new();
        let summary = walk_tree(&shard, &locate, 0, false, |node| {
            seen.push(node.vpid);
        });
        assert_eq!(seen, vec![0]);
        assert_eq!(summary.visited, 1);
        assert_eq!(summary.ok, 1);
        assert_eq!(summary.bad, 0);
        assert_eq!(summary.max_depth, 1);
        assert!(!summary.cycle);
    }

    #[test]
    fn walk_resolves_to_two_pages_via_arithmetic() {
        let dir = tempfile::tempdir().unwrap();
        let shard = synth_test_shard(&dir);
        let locate = Locate::open(&shard).unwrap();
        let mut visited_vpids = Vec::new();
        let summary = walk_tree(&shard, &locate, 0, false, |node| {
            visited_vpids.push(node.vpid);
        });
        // We have only one leaf at vpid=0 because the second page does
        // not have an internal pointing at it -- we deliberately did not
        // wire the root as an internal. So traversal stays at 0.
        assert_eq!(visited_vpids, vec![0]);
        assert_eq!(summary.max_depth, 1);
        assert!(!summary.cycle);
    }

    #[test]
    fn walk_tolerates_garbage_internal_page() {
        // Construct: a root page that claims to be Internal but is
        // actually a zero-filled buffer. walk_tree must not panic.
        let dir = tempfile::tempdir().unwrap();
        let shard = synth_test_shard(&dir);
        let locate = Locate::open(&shard).unwrap();
        // vpid 0 has magic+type=Leaf. Build a synthetic vpid 1 with
        // LCBP magic and page_type=Internal but zero payload to ensure
        // item decode fails cleanly.
        let mut bad = [0u8; PAGE_SIZE];
        bad[..4].copy_from_slice(b"LCBP");
        bad[4] = page::PageType::Internal as u8; // claims Internal
        page::page_set_vpid(&mut bad, 1);
        // No actual items encoded -- iter_internal_children will fail
        // and return empty, so traversal does not descend and does not
        // panic.
        let mut count = 0;
        let summary = walk_tree(&shard, &locate, 1, false, |_| count += 1);
        // We did not write `bad` into the .block file -- the on-disk
        // page at vpid 1 is the empty leaf. So count == 1 and summary
        // reflects a healthy single-page tree (page_type = Leaf on disk).
        assert_eq!(count, 1);
        // Reading still works (the on-disk page has Leaf not Internal);
        // summary was able to classify it as Leaf and walk terminates.
        assert_eq!(summary.unread, 0);
    }

    #[test]
    fn bfs_travel_path_walks_to_leaf_when_target_is_root() {
        let dir = tempfile::tempdir().unwrap();
        let shard = synth_test_shard(&dir);
        let locate = Locate::open(&shard).unwrap();
        let r = bfs_travel_path(&shard, &locate, 0, |n| n.vpid == 0);
        assert!(r.matched.is_some());
        assert_eq!(r.trail, vec![(0u64, 1u32)]);
    }

    #[test]
    fn bfs_travel_path_unfound_returns_empty_trail() {
        let dir = tempfile::tempdir().unwrap();
        let shard = synth_test_shard(&dir);
        let locate = Locate::open(&shard).unwrap();
        let r = bfs_travel_path(&shard, &locate, 0, |n| n.vpid == 9999);
        assert!(r.matched.is_none());
        assert!(r.trail.is_empty());
    }

    /// Build a corrupt directory with a bad page at vpid 1, then walk it
    /// and verify the walk identifies the bad page.
    #[test]
    fn walk_corrupt_page_detected() {
        let dir = tempfile::tempdir().unwrap();
        let shard_dir = dir.path().join("shard_0");
        std::fs::create_dir_all(&shard_dir).unwrap();

        // Page 0: fresh leaf (healthy)
        let mut block = vec![0u8; PAGE_SIZE * 2];
        let mut root = page::leaf_new();
        page::page_set_vpid(&mut root, 0);
        block[..PAGE_SIZE].copy_from_slice(&root);

        // Page 1: corrupt page — LCBP magic but wrong page_type byte (Meta=1)
        let mut corrupt = [0u8; PAGE_SIZE];
        corrupt[..4].copy_from_slice(b"LCBP");
        corrupt[4] = 1u8; // PageType::Meta = 1, but this "page 1" is at a
                          // vpid where the tree expects Leaf or Internal.
        page::page_set_vpid(&mut corrupt, 1);
        block[PAGE_SIZE..].copy_from_slice(&corrupt);

        std::fs::write(shard_dir.join("000000.block"), &block).unwrap();
        std::fs::write(shard_dir.join("page.mate"), vec![0u8; 1024 * 1024]).unwrap();

        let shard = ShardDir {
            id: 0,
            path: shard_dir.clone(),
            block_files: vec![crate::dir::BlockFile {
                file_id: 0,
                path: shard_dir.join("000000.block"),
                size_bytes: (PAGE_SIZE * 2) as u64,
            }],
            page_mate: Some(shard_dir.join("page.mate")),
            pid_state: None,
            wal_segments: Vec::new(),
        };
        let locate = Locate::open(&shard).unwrap();

        // Walk vpid 0 (healthy leaf) — should find 1 page, ok=1
        let mut visited = Vec::new();
        let summary = walk_tree(&shard, &locate, 0, false, |node| {
            visited.push(node.vpid);
        });
        assert_eq!(visited, vec![0]);
        assert_eq!(summary.ok, 1);
        assert_eq!(summary.bad, 0);

        // Walk vpid 1 (corrupt — bad type) — should detect the issue
        let mut visited2 = Vec::new();
        let summary2 = walk_tree(&shard, &locate, 1, false, |node| {
            visited2.push(node.vpid);
        });
        assert_eq!(visited2, vec![1]);
        // The page has LCBP magic + correct vpid, but free_off may be 0
        // which is out of range. Let the decoder classify it.
        // We just assert that the walk did not panic and that the page
        // was visited (the summary visited count is 1).
        assert_eq!(summary2.visited, 1);
        // At minimum, the page should be classified as visited and not
        // be "unread" (it was readable, just structurally bad).
        let was_unread_or_bad = summary2.bad > 0 || summary2.unread > 0;
        assert!(
            was_unread_or_bad,
            "corrupt page must be classified as bad or unread, got ok={}",
            summary2.ok
        );
    }

    /// Test that in-order traversal returns keys in sorted order.
    #[test]
    fn walk_in_order_returns_sorted_keys() {
        let dir = tempfile::tempdir().unwrap();
        let shard_dir = dir.path().join("shard_0");
        std::fs::create_dir_all(&shard_dir).unwrap();

        // Build a leaf page with multiple keys inserted.
        let mut page = page::leaf_new();
        page::page_set_vpid(&mut page, 0);
        page::leaf_insert(&mut page, b"bravo", b"v2").unwrap();
        page::leaf_insert(&mut page, b"alpha", b"v1").unwrap();
        page::leaf_insert(&mut page, b"delta", b"v4").unwrap();
        page::leaf_insert(&mut page, b"charlie", b"v3").unwrap();

        let mut block = vec![0u8; PAGE_SIZE];
        block[..PAGE_SIZE].copy_from_slice(&page);
        std::fs::write(shard_dir.join("000000.block"), &block).unwrap();
        std::fs::write(shard_dir.join("page.mate"), vec![0u8; 1024 * 1024]).unwrap();

        let shard = ShardDir {
            id: 0,
            path: shard_dir.clone(),
            block_files: vec![crate::dir::BlockFile {
                file_id: 0,
                path: shard_dir.join("000000.block"),
                size_bytes: PAGE_SIZE as u64,
            }],
            page_mate: Some(shard_dir.join("page.mate")),
            pid_state: None,
            wal_segments: Vec::new(),
        };
        let locate = Locate::open(&shard).unwrap();

        let mut keys = Vec::new();
        let summary = walk_tree_in_order(&shard, &locate, 0, false, |key, _value| {
            keys.push(key.to_vec());
        });

        // Keys should be in BTree order: alpha, bravo, charlie, delta
        assert_eq!(
            keys.len(),
            4,
            "expected 4 keys, got {}: {:?}",
            keys.len(),
            keys
        );
        assert_eq!(&keys[0], b"alpha");
        assert_eq!(&keys[1], b"bravo");
        assert_eq!(&keys[2], b"charlie");
        assert_eq!(&keys[3], b"delta");
        assert_eq!(summary.ok, 4);
        assert_eq!(summary.visited, 1);
        assert_eq!(summary.bad, 0);
    }

    // unused helper for manual item synthesis; referenced to satisfy
    // dead-code analysis and to verify leaf_insert remains reachable.
    fn _placeholder_keeps_page_use() {
        let _ = page::leaf_new();
    }
}

/// ⭐ 审计新 P1-19 回归: internal 页的最左子树 (first_child 存于页头
/// vpid) 必须被 in-order 遍历覆盖. 旧实现只跟 item child_vpid —
/// 每个 internal 页漏掉整个左子树 (export 数据不完整).
#[test]
fn in_order_walk_includes_first_child_subtree() {
    let dir = tempfile::tempdir().unwrap();
    let shard_dir = dir.path().join("shard_0");
    std::fs::create_dir_all(&shard_dir).unwrap();
    let mut block = vec![0u8; PAGE_SIZE * 3];
    // vpid 0: internal root — 页头 first_child=1, separator "m" → child 2
    let mut root = page::internal_new();
    page::page_set_vpid(&mut root, 1);
    page::internal_insert(&mut root, b"m", 2).unwrap();
    block[..PAGE_SIZE].copy_from_slice(&root);
    // vpid 1: 左子树叶子 (修复前整个被漏)
    let mut l = page::leaf_new();
    page::page_set_vpid(&mut l, 1);
    page::leaf_insert(&mut l, b"a", b"va").unwrap();
    page::leaf_insert(&mut l, b"b", b"vb").unwrap();
    block[PAGE_SIZE..2 * PAGE_SIZE].copy_from_slice(&l);
    // vpid 2: 右子树叶子
    let mut r = page::leaf_new();
    page::page_set_vpid(&mut r, 2);
    page::leaf_insert(&mut r, b"x", b"vx").unwrap();
    page::leaf_insert(&mut r, b"y", b"vy").unwrap();
    block[2 * PAGE_SIZE..3 * PAGE_SIZE].copy_from_slice(&r);
    std::fs::write(shard_dir.join("000000.block"), &block).unwrap();
    // page.mate: slot i = vpid i 的 pid (file 0, chunk 0, page i).
    // 注意: 全零 mate 会被 lookup_mate 无校验地解码成 pid 0 — 所有 vpid
    // 都指到 page 0 (scanner 既有行为), 测试必须写真值 slot.
    let mut mate = vec![0u8; 8 * 4];
    for (vpid, slot) in mate.chunks_exact_mut(8).enumerate().take(3) {
        let pid = page::PidLocation {
            file_id: 0,
            chunk_idx: 0,
            page_idx: vpid as u16,
            flags: 0,
        };
        slot.copy_from_slice(&pid.to_bytes());
    }
    std::fs::write(shard_dir.join("page.mate"), &mate).unwrap();

    let shard = ShardDir {
        id: 0,
        path: shard_dir.clone(),
        block_files: vec![crate::dir::BlockFile {
            file_id: 0,
            path: shard_dir.join("000000.block"),
            size_bytes: (PAGE_SIZE * 3) as u64,
        }],
        page_mate: Some(shard_dir.join("page.mate")),
        pid_state: None,
        wal_segments: Vec::new(),
    };
    let locate = Locate::open(&shard).unwrap();

    // in-order 遍历必须含全部 4 个 key (修复前只有 x,y)
    let mut keys = Vec::new();
    walk_tree_in_order(&shard, &locate, 0, false, |k, _| keys.push(k.to_vec()));
    assert_eq!(
        keys,
        vec![b"a".to_vec(), b"b".to_vec(), b"x".to_vec(), b"y".to_vec()],
        "in-order 遍历漏掉了 first_child 子树"
    );

    // BFS walk 也必须覆盖左子树页
    let mut seen = Vec::new();
    let s2 = walk_tree(&shard, &locate, 0, false, |n| seen.push(n.vpid));
    assert_eq!(s2.bad, 0, "合成树不应有坏页: {s2:?}");
    assert!(seen.contains(&1), "walk_tree 漏掉 first_child 页 (vpid 1)");
    assert!(seen.contains(&2), "walk_tree 漏掉 separator 页 (vpid 2)");
}

/// ⭐ 审计 P2 (2026-10-17): strict 模式必须**真的**生效 — 遇到坏页记录
/// `strict_hit` 并中止遍历; tolerant (默认) 只记数继续.
///
/// 旧实现 `--strict`/`--tolerant` 解析后从不读取 (CLI flag 空操作).
#[test]
fn walk_strict_mode_halts_on_first_bad_page() {
    let dir = tempfile::tempdir().unwrap();
    let shard_dir = dir.path().join("shard_0");
    std::fs::create_dir_all(&shard_dir).unwrap();

    let mut block = vec![0u8; PAGE_SIZE * 2];
    let mut root = page::leaf_new();
    page::page_set_vpid(&mut root, 0);
    block[..PAGE_SIZE].copy_from_slice(&root);
    // vpid 1: 坏页 (LCBP + vpid 正确, 但 page_type=Meta 出现在 btree 位置)
    let mut corrupt = [0u8; PAGE_SIZE];
    corrupt[..4].copy_from_slice(b"LCBP");
    corrupt[4] = 1u8;
    page::page_set_vpid(&mut corrupt, 1);
    block[PAGE_SIZE..].copy_from_slice(&corrupt);
    std::fs::write(shard_dir.join("000000.block"), &block).unwrap();
    std::fs::write(shard_dir.join("page.mate"), vec![0u8; 1024 * 1024]).unwrap();

    let shard = ShardDir {
        id: 0,
        path: shard_dir.clone(),
        block_files: vec![crate::dir::BlockFile {
            file_id: 0,
            path: shard_dir.join("000000.block"),
            size_bytes: (PAGE_SIZE * 2) as u64,
        }],
        page_mate: Some(shard_dir.join("page.mate")),
        pid_state: None,
        wal_segments: Vec::new(),
    };
    let locate = Locate::open(&shard).unwrap();

    // tolerant (默认): 坏页只记数, 不置 strict_hit
    let s = walk_tree(&shard, &locate, 1, false, |_| {});
    assert!(s.strict_hit.is_none(), "tolerant 不得置 strict_hit");
    assert!(s.bad + s.unread > 0, "坏页应被记数");

    // strict: 记 strict_hit (命令层据此返回 Err → main 退出码 2)
    let s = walk_tree(&shard, &locate, 1, true, |_| {});
    let hit = s.strict_hit.expect("strict 必须记录第一个坏页");
    assert!(hit.contains("vpid 1"), "hit 应带 vpid: {hit}");
}
