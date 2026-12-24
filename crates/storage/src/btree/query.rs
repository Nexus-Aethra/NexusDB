use std::collections::BTreeSet;

use page::{PageType, Vpid, leaf_get_with, page_type};

use crate::pager::Pager;

use super::travel::{travel_to_leaf_guided, travel_to_leaf_ro};
use super::types::BTreeError;

// =====================================================================
// btree_lookup: 走 travel 找 key
// =====================================================================

/// 在 root_vpid 指向的 BTree 中查找 key. 返回 Some(value) 或 None.
///
/// 走 `travel_to_leaf_guided` 直达 leaf, 用 `leaf_get_with` 回调零拷贝取值.
pub async fn btree_lookup(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
) -> Result<Option<Vec<u8>>, BTreeError> {
    // 委托给 btree_lookup_with, 物化 value 为 Vec<u8>.
    btree_lookup_with(pager, root_vpid, key, |v| v.to_vec()).await
}

/// ⭐ 零拷贝版 lookup: 命中时以 `&[u8]` 借用回调, 避免 value `to_vec` 物化.
///
/// **用途**: 存在性判定 (SETNX/MSETNX via table_exists) / 值窥视 / 直接编码进回复帧.
/// 回调在 leaf page buffer 仍在 page_pool 期间执行, 返回后 buffer 归还池.
///
/// **零拷贝语义**: 回调收到的是 leaf page 内部的 value 切片, 无额外 alloc.
pub async fn btree_lookup_with<R>(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
    f: impl FnOnce(&[u8]) -> R,
) -> Result<Option<R>, BTreeError> {
    // The leaf guide cache is per-shard and invalidated on every split.  A
    // hit skips all internal-page reads and route decoding; the leaf is still
    // read through Pager so NowChunks/COW visibility is unchanged.  Set
    // NEXUS_LEAF_CACHE=0 for an apples-to-apples rollback benchmark.
    if leaf_cache_enabled()
        && let Some(leaf_vpid) = pager.leaf_cache().lookup(root_vpid, key)
    {
        let leaf_bytes = pager.read(leaf_vpid).await?;
        let out = leaf_get_with(&leaf_bytes[..], key, f);
        crate::page_pool::recycle(leaf_bytes);
        return Ok(out);
    }

    let (guide, leaf_bytes) = travel_to_leaf_guided(pager, root_vpid, key).await?;
    let out = leaf_get_with(&leaf_bytes[..], key, f);
    crate::page_pool::recycle(leaf_bytes);
    if leaf_cache_enabled() {
        pager.leaf_cache().insert(root_vpid, guide);
    }
    Ok(out)
}

fn leaf_cache_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var("NEXUS_LEAF_CACHE").ok().as_deref() != Some("0"))
}

// =====================================================================
// btree_delete: 走 travel 删 key (暂不实现 merge)
// =====================================================================

/// 删除 key. 返回 true 表示存在并删除.
///
/// **简化**: 暂不实现 merge / underflow 处理. 删后 leaf 可能空, 留 polish.
pub async fn btree_delete(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
) -> Result<bool, BTreeError> {
    use page::leaf_delete;
    let (leaf_vpid, mut leaf_bytes) = travel_to_leaf_ro(pager, root_vpid, key).await?;
    let existed = leaf_delete(&mut leaf_bytes, key)?;
    if existed {
        let mut batch = pager.new_write_batch();
        batch.add(leaf_vpid, leaf_bytes);
        batch.submit(pager).await?; // submit 内 memcpy 后归还页池
    } else {
        crate::page_pool::recycle(leaf_bytes);
    }
    Ok(existed)
}

// =====================================================================
// btree_update: 走 travel 找 leaf 然后 leaf_update (不触发 split)
// =====================================================================

/// 更新 key 对应的 value. 返回 Ok(true) 表示成功, Ok(false) 表示 key 不存在.
///
/// **不触发 split**: value 长度变化可能让 leaf 变满, 但 leaf_update 设计为
/// 原地替换 (new_n == old_n 时), 一般不会触发 split. 如果新 value 比旧 value
/// 大很多导致空间不够, 会返回 `PageFull` 错误, caller 应改用 delete + insert.
///
/// **简化版**: 走 travel → leaf_update → PageWriteBatch 写回. 不走 split 传播.
pub async fn btree_update(
    pager: &mut Pager,
    root_vpid: Vpid,
    key: &[u8],
    new_value: &[u8],
) -> Result<bool, BTreeError> {
    use page::leaf_update;
    let (leaf_vpid, mut leaf_bytes) = travel_to_leaf_ro(pager, root_vpid, key).await?;
    let updated = leaf_update(&mut leaf_bytes, key, new_value)?;
    if updated {
        let mut batch = pager.new_write_batch();
        batch.add(leaf_vpid, leaf_bytes);
        batch.submit(pager).await?; // submit 内 memcpy 后归还页池
    } else {
        crate::page_pool::recycle(leaf_bytes);
    }
    Ok(updated)
}

// =====================================================================
// btree_scan_leaves: 收集所有 leaf vpid (供 list_tables / 全量 dump 用)
// =====================================================================

/// 走 BTree 收集所有 leaf vpid. 单层直接返回 [root_vpid]; 多层走 internal page
/// 收集所有 first_child / separator 指向的 child vpid (递归) 直到 leaf.
///
/// **实现**:
/// - 读 root page
/// - Leaf → 返回 [root_vpid]
/// - Internal → first_child 进 list + 遍历所有 separator 的 child_vpid 进 list,
///   然后对每个 child 递归.
pub async fn btree_collect_leaves(
    pager: &mut Pager,
    root_vpid: Vpid,
) -> Result<Vec<Vpid>, BTreeError> {
    let mut acc = Vec::new();
    let mut visited: BTreeSet<Vpid> = BTreeSet::new();
    let mut stack = vec![root_vpid];

    while let Some(vpid) = stack.pop() {
        if !visited.insert(vpid) {
            // Reached twice: a catalog cycle or a shared subtree. Walking it
            // again would loop forever on a corrupted directory.
            return Err(BTreeError::CycleDetected { vpid });
        }
        let page = pager.read(vpid).await?;
        match page_type(&page[..]) {
            PageType::Leaf => {
                acc.push(vpid);
            }
            PageType::Internal => {
                // first_child 是 page header vpid 字段
                let first_child = page::page_vpid(&page[..]);
                stack.push(first_child);
                // 遍历所有 separator 收集 child vpid
                let idx = page::PageIndex::load(&page[..], page::ItemKind::Internal)
                    .map_err(BTreeError::Page)?;
                // 段内顺序扫描 + 段间跳转
                let mut seg_idx = 0usize;
                while seg_idx < idx.segments.len() {
                    let seg = &idx.segments[seg_idx];
                    let mut ptr =
                        page::InternalItemPtr::new(&page[..], seg.first_item_off as usize)
                            .map_err(BTreeError::Page)?;
                    if seg_idx == 0 && ptr.key().is_empty() {
                        // 跳哨兵
                        if let Some(next) = ptr.next().map_err(BTreeError::Page)? {
                            ptr = next;
                        } else {
                            seg_idx += 1;
                            continue;
                        }
                    }
                    loop {
                        let child = ptr.child_vpid();
                        // A right page produced by `internal_split` has no
                        // sentinel: its first item repeats the header's
                        // `first_child`. Skip that duplicate so only a genuine
                        // cycle (or shared subtree) trips the visited check.
                        if child != first_child {
                            stack.push(child);
                        }
                        match ptr.next().map_err(BTreeError::Page)? {
                            Some(next) => ptr = next,
                            None => break,
                        }
                    }
                    seg_idx += 1;
                }
            }
            other => {
                return Err(BTreeError::BadPageType {
                    vpid,
                    page_type: other,
                });
            }
        }
    }

    Ok(acc)
}
