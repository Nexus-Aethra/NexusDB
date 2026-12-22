// Scanner Tree 遍历与节点读取（从 tree.rs 拆出）。
use std::collections::BTreeSet;

use page::{decode_item, page_vpid, PageType};

use crate::dir::ShardDir;
use crate::page_decode::BadKind;
use crate::page_io;
use crate::pid::{DiskCoord, Locate};

use super::types::{bad_kind_name, BfsResult, NodeBad, TreeNode, WalkSummary};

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

pub(crate) fn do_in_order<F>(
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

/// Read one page and turn it into a [`TreeNode`]; structural integrity
/// is reported via `node.bad` rather than as an error.
pub(crate) fn read_node(shard: &ShardDir, locate: &Locate, vpid: u64) -> TreeNode {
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

pub(crate) fn read_buf(shard: &ShardDir, locate: &Locate, vpid: u64) -> Option<Box<[u8]>> {
    let coord = locate
        .resolve(vpid, crate::pid::Strategy::MateThenArithmetic)
        .ok()?;
    match page_io::read_page(shard, coord) {
        page_io::PageRead::Ok(b) => Some(b),
        _ => None,
    }
}

pub(crate) fn page_read_reason(r: &page_io::PageRead) -> String {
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
pub(crate) fn iter_internal_children(buf: &[u8]) -> Vec<u64> {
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
