use page::{Vpid, leaf_get};

use crate::pager::Pager;

use super::travel::{LeafGuide, travel_to_leaf_guided};
use super::types::BTreeError;

/// ⭐ 批量 lookup: 排序迭代 + LeafGuide 区间复用 (同 leaf 的 key 免重复 travel).
///
/// 结果按**原输入顺序**返回. 返回值附带 travel 次数 (观测/测试用).
pub async fn btree_lookup_many(
    pager: &mut Pager,
    root_vpid: Vpid,
    keys: &[&[u8]],
) -> Result<(Vec<Option<Vec<u8>>>, usize), BTreeError> {
    let mut results: Vec<Option<Vec<u8>>> = vec![None; keys.len()];
    if keys.is_empty() {
        return Ok((results, 0));
    }
    // 排序索引 (原顺序回填)
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_by(|&a, &b| keys[a].cmp(keys[b]));

    let mut travels = 0usize;
    let mut cur: Option<(LeafGuide, crate::page_pool::PageBuf)> = None;
    for &i in &order {
        let key = keys[i];
        let hit = matches!(&cur, Some((g, _)) if g.contains(key));
        if !hit {
            if let Some((_, old)) = cur.take() {
                crate::page_pool::recycle(old);
            }
            cur = Some(travel_to_leaf_guided(pager, root_vpid, key).await?);
            travels += 1;
        }
        let (_, leaf_bytes) = cur.as_ref().expect("just filled");
        results[i] = leaf_get(&leaf_bytes[..], key);
    }
    if let Some((_, old)) = cur.take() {
        crate::page_pool::recycle(old);
    }
    Ok((results, travels))
}

/// ⭐ Phase R: 前缀范围扫描. 顺序遍历所有 key 以 `prefix` 开头的行,
/// 每命中一项以 (physical_key, value) 借用回调; 回调 `Break` 早停
/// (limit / 上层提前结束).
///
/// **跨 leaf**: `travel_to_leaf_guided(start)` → `leaf_scan_from` 扫本 leaf →
/// 本 leaf 扫尽后 `next = guide.upper` (下一 leaf 下界); `upper==None` 或
/// `upper` 不再以 `prefix` 开头 → 后续 leaf 全越界, 停. 有序 BTree 中
/// 首个不带 prefix 的 key 即全局下界, 回调内 `Break` 实现早停.
pub async fn btree_scan<F: FnMut(&[u8], &[u8]) -> core::ops::ControlFlow<()>>(
    pager: &mut Pager,
    root_vpid: Vpid,
    prefix: &[u8],
    f: &mut F,
) -> Result<(), BTreeError> {
    btree_scan_from(pager, root_vpid, prefix, prefix, f).await
}

/// ⭐ Q4 (SQL 索引): 从 `start` (>= prefix) 开始的前缀扫描 — 范围查询
/// (`WHERE idx >= lo`) 跳过下界之前的行, 不必从前缀头扫起.
/// `btree_scan` = `btree_scan_from(start = prefix)`. 上界由回调 Break 实现.
pub async fn btree_scan_from<F: FnMut(&[u8], &[u8]) -> core::ops::ControlFlow<()>>(
    pager: &mut Pager,
    root_vpid: Vpid,
    start: &[u8],
    prefix: &[u8],
    f: &mut F,
) -> Result<(), BTreeError> {
    use core::ops::ControlFlow;
    let mut start: Vec<u8> = start.to_vec();
    let mut leaf_count = 0u32;
    let mut _total_keys = 0u64;
    loop {
        let (guide, leaf_bytes) = travel_to_leaf_guided(pager, root_vpid, &start).await?;
        let kc = page::page_key_count(&leaf_bytes[..]);
        // 本 leaf 扫 key >= start; 首遇不带 prefix 的 key → Break (全局下界)
        let mut scanned = 0u64;
        let flow = page::leaf_scan_from(&leaf_bytes[..], &start, &mut |k: &[u8], v: &[u8]| {
            if !k.starts_with(prefix) {
                return ControlFlow::Break(());
            }
            scanned += 1;
            f(k, v)
        });
        leaf_count += 1;
        _total_keys += scanned;
        let upper = guide.upper.clone();
        // ⭐ DIAG: 扫描路径追踪 (NLOG_DIAG=1)
        if crate::chunk_writer::diag_enabled() {
            eprintln!(
                "[DIAG-SCAN] leaf#{leaf_count} vpid={} key_count={kc} scanned={scanned} \
                 upper={upper:?} start={start:?}",
                guide.leaf_vpid
            );
        }
        crate::page_pool::recycle(leaf_bytes);
        // 回调 Break (limit) 或 前缀越界 → 全局结束
        if matches!(flow, ControlFlow::Break(())) {
            return Ok(());
        }
        // 本 leaf 扫尽, 去下一 leaf; upper==None (最右 leaf) 或 upper 越前缀 → 停
        match upper {
            Some(next) if next.starts_with(prefix) => start = next,
            _ => return Ok(()),
        }
    }
}
