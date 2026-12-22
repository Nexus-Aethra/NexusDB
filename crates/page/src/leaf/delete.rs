// Leaf page 子模块：delete。
use super::*;
use crate::checkpoint::MIN_PER_CHECKPOINT;
use crate::dprintln;
use crate::error::PageError;
use crate::header::PAGE_HEADER_SIZE;
use crate::header::PageType;
use crate::header::page_free_off;
use crate::header::page_key_count;
use crate::header::page_set_free_off;
use crate::header::page_set_key_count;
use crate::header::page_type;
use crate::index::PageIndex;
use crate::item::ItemKind;
use crate::item::decode_item;
use crate::item::encode_leaf_item;
use crate::ptr::LeafItemPtr;

/// 在 leaf page 中删除 key. 返回 true 表示 key 存在并已删除.
pub fn leaf_delete(page: &mut [u8], key: &[u8]) -> Result<bool, PageError> {
    dprintln!(
        leaf,
        "[LEAF_DELETE] called key={:?} key_count={} free_off={}",
        std::str::from_utf8(key).unwrap_or("?"),
        page_key_count(page),
        page_free_off(page)
    );
    if page_type(page) != PageType::Leaf {
        return Err(PageError::InvalidPageType {
            expected: PageType::Leaf,
            got: page_type(page),
        });
    }
    if key.is_empty() {
        return Err(PageError::ItemDecode(
            "empty key is reserved for sentinel".into(),
        ));
    }
    if page_key_count(page) == 0 {
        return Ok(false);
    }

    let mut idx = PageIndex::load(page, ItemKind::Leaf)?;
    dprintln!(
        leaf,
        "[LEAF_DELETE] PageIndex loaded: key_count={} segments={}",
        idx.key_count,
        idx.segments.len()
    );

    // 1. 段二分 + 段内 next() 找 key 所在位置
    let seg_idx = idx.locate_segment(key);
    let seg = &idx.segments[seg_idx];
    let mut ptr = LeafItemPtr::new(page, seg.first_item_off as usize)?;
    if seg_idx == 0 && ptr.key().is_empty() {
        ptr = match ptr
            .next()
            .map_err(|e| PageError::ItemDecode(format!("next: {e}")))?
        {
            Some(p) => p,
            None => return Ok(false),
        };
    }
    // 顺序扫描 — 找到 target item 位置 + 记录 target 的 full key (用于后面 k+1 重写)
    let mut target_off = ptr.byte_offset();
    let mut target_n = ptr.total_len();
    let mut prev_key = ptr.key().to_vec();
    dprintln!(
        leaf,
        "[LEAF_DELETE] start scan: key={:?} ptr_off={} ptr_n={} prev_key={:?}",
        std::str::from_utf8(key).unwrap_or("?"),
        target_off,
        target_n,
        String::from_utf8_lossy(&prev_key)
    );
    loop {
        if prev_key == key {
            dprintln!(
                leaf,
                "[LEAF_DELETE] matched: target_off={} target_n={} prev_key={:?}",
                target_off,
                target_n,
                String::from_utf8_lossy(&prev_key)
            );
            break;
        }
        let cur_off = target_off + target_n;
        let next_free = page_free_off(page) as usize;
        if cur_off >= next_free {
            dprintln!(
                leaf,
                "[LEAF_DELETE] not found: cur_off={} next_free={}",
                cur_off,
                next_free
            );
            return Ok(false);
        }
        let (next_item, next_n) = decode_item(page, cur_off, ItemKind::Leaf)?;
        prev_key = next_item.full_key(&prev_key)?;
        target_off = cur_off;
        target_n = next_n;
    }
    // target_full_key = prev_key (循环退出时 prev_key = target 的 full key)
    let target_full_key = prev_key.clone();
    // ⭐ 审计 P2 (2026-10-17): target_prev_key 只喂给下面的 dprintln! (调试
    // 打印), 旧实现每次删除都白做一次全页扫描 (reconstruct_key_before 从页头
    // 顺序 decode 到 target = O(N)). 与 dprintln! 同条件惰性化.
    let target_prev_key = if crate::debug::debug_on("leaf") && target_off > PAGE_HEADER_SIZE {
        reconstruct_key_before(page, target_off, ItemKind::Leaf)?
    } else {
        Vec::new() // target 是哨兵, 但实际我们禁止空 key 删除, 所以不会到这里
    };

    // 预计算: target_seg_idx, k+1 是否是下一段段首, target 是否是当前段段首
    // (必须在物理删除前算, 因为物理删除后 target_seg_idx 失效)
    let target_seg_idx = idx.find_segment_by_offset(target_off);
    let k1_orig_off = target_off + target_n;
    let k1_is_seg_start = target_seg_idx + 1 < idx.segments.len()
        && idx.segments[target_seg_idx + 1].first_item_off as usize == k1_orig_off;
    // target 若是当前 cp 段段首, 删除后 k+1 变新段首, 必须用 shared=0 编码
    let target_was_seg_start = target_off == idx.segments[target_seg_idx].first_item_off as usize;
    dprintln!(
        leaf,
        "[LEAF_DELETE] pre: target_seg_idx={} k1_orig_off={} k1_is_seg_start={} target_was_seg_start={}",
        target_seg_idx,
        k1_orig_off,
        k1_is_seg_start,
        target_was_seg_start
    );

    // 2. 物理删除
    let free_off = page_free_off(page) as usize;
    page.copy_within(target_off + target_n..free_off, target_off);
    page_set_free_off(page, (free_off - target_n) as u16);
    page_set_key_count(page, page_key_count(page) - 1);

    // 3. 重写下一个 item 的 shared_prefix_len (prev_key 变了).
    //    物理删除后, 原来 k+1 的 prev_key 从 (target item) 变成 (target - 1).
    //    需要用 target-1 的 full key 作为新的 prev_key 重新编码 k+1.
    //
    //    **重要**: 若 k+1 正好是 cp[target_seg_idx+1] 段首, 必须用 shared=0 编码
    //    (因为 cp 段首必须是 shared=0, 否则 PageIndex::load 失败).
    let next_off = target_off;
    let mut k1_delta: isize = 0;
    let mut k1_full_key: Vec<u8> = Vec::new();
    if next_off < page_free_off(page) as usize {
        dprintln!(
            leaf,
            "[LEAF_DELETE] rewrite k+1: target_off={} target_full_key={:?} target_prev_key={:?} next_off={} free_off={}",
            target_off,
            String::from_utf8_lossy(&target_full_key),
            String::from_utf8_lossy(&target_prev_key),
            next_off,
            page_free_off(page)
        );
        // 重新算 target-1 的 full key (作为 k+1 的新 prev_key)
        let new_prev_key = reconstruct_key_before(page, next_off, ItemKind::Leaf)?;
        // 解码 k+1
        let (k1_item, k1_old_n) = decode_item(page, next_off, ItemKind::Leaf)?;
        dprintln!(
            leaf,
            "[LEAF_DELETE] k1 decoded: shared={} unshared_len={} value_len={} old_n={} value={:?}",
            k1_item.shared_prefix_len,
            k1_item.key_unshared_len,
            k1_item.value_len,
            k1_old_n,
            std::str::from_utf8(k1_item.value).unwrap_or("?")
        );
        // k+1 的 full key 用**原 prev** (target 的 full key) 还原, 不是 new_prev_key.
        // 因为 k1_item 编码时 shared_prefix_len 是基于 target (旧 prev) 的.
        k1_full_key = k1_item.full_key(&target_full_key)?;
        dprintln!(
            leaf,
            "[LEAF_DELETE] k1 full_key={:?} new_prev={:?} k1_is_seg_start={} target_seg_idx={} segments.len={}",
            String::from_utf8_lossy(&k1_full_key),
            String::from_utf8_lossy(&new_prev_key),
            k1_is_seg_start,
            target_seg_idx,
            idx.segments.len()
        );
        if k1_is_seg_start {
            dprintln!(
                leaf,
                "[LEAF_DELETE] k1 next seg first_item_off={} (should match next_off={})",
                idx.segments[target_seg_idx + 1].first_item_off,
                next_off
            );
        }
        // 决定 k+1 编码时的 prev_key:
        //   若 k+1 是某 cp 段段首 (k1_is_seg_start), 或 target 原来是当前段段首
        //   (target_was_seg_start), k+1 变新段首, 必须用 shared=0 (即 prev = "") 编码.
        //   否则用 new_prev_key (target-1 的 full key).
        let k1_becomes_seg_start = k1_is_seg_start || target_was_seg_start;
        let prev_for_k1: Vec<u8> = if k1_becomes_seg_start {
            Vec::new()
        } else {
            new_prev_key.clone()
        };
        dprintln!(
            leaf,
            "[LEAF_DELETE] prev_for_k1={:?} (k1_becomes_seg_start={}, k1_is_seg_start={}, target_was_seg_start={})",
            String::from_utf8_lossy(&prev_for_k1),
            k1_becomes_seg_start,
            k1_is_seg_start,
            target_was_seg_start
        );
        // 重新编码 k+1
        let mut buf = [0u8; 4096];
        let k1_new_n = encode_leaf_item(&mut buf, &prev_for_k1, &k1_full_key, k1_item.value)?;
        dprintln!(
            leaf,
            "[LEAF_DELETE] k1 new_n={} k1_old_n={} k1_is_seg_start={}",
            k1_new_n,
            k1_old_n,
            k1_is_seg_start
        );
        k1_delta = k1_new_n as isize - k1_old_n as isize;
        if k1_delta != 0 {
            let cur_free = page_free_off(page) as usize;
            page.copy_within(
                next_off + k1_old_n..cur_free,
                (next_off as isize + k1_new_n as isize) as usize,
            );
            page_set_free_off(page, (cur_free as isize + k1_delta) as u16);
        }
        page[next_off..next_off + k1_new_n].copy_from_slice(&buf[..k1_new_n]);
    }

    // 4. 更新 PageIndex:
    //    - 删除的 item 所在段 item_count -= 1
    //    - 后续段 first_item_off 加上 delta (delete -target_n, k+1 re-encode +k1_delta)
    dprintln!(
        leaf,
        "[LEAF_DELETE] update idx: target_off={} target_n={} k1_delta={} net_delta={} target_seg_idx={}",
        target_off,
        target_n,
        k1_delta,
        k1_delta - target_n as isize,
        target_seg_idx
    );
    idx.segments[target_seg_idx].item_count -= 1;
    let net_delta = k1_delta - target_n as isize;
    if k1_is_seg_start {
        dprintln!(
            leaf,
            "[LEAF_DELETE] k+1 at next seg start, special-case cp[{}]",
            target_seg_idx + 1
        );
        idx.segments[target_seg_idx + 1].first_item_off =
            (idx.segments[target_seg_idx + 1].first_item_off as isize - target_n as isize) as u16;
        for s in idx.segments.iter_mut().skip(target_seg_idx + 2) {
            s.first_item_off = (s.first_item_off as isize + net_delta) as u16;
        }
    } else if target_was_seg_start {
        dprintln!(
            leaf,
            "[LEAF_DELETE] target was seg start, k+1 becomes new head of cp[{}]",
            target_seg_idx
        );
        // 当前段 first_item_off 不变 (k+1 现在在该位置)
        // 但 first_full_key 需要更新为 k+1 的 full key (如果 k+1 存在)
        if !k1_full_key.is_empty() {
            idx.segments[target_seg_idx].first_full_key = k1_full_key.clone();
        }
        // 后续段 (target_seg_idx+1..) 全部应用 net_delta
        for s in idx.segments.iter_mut().skip(target_seg_idx + 1) {
            s.first_item_off = (s.first_item_off as isize + net_delta) as u16;
        }
    } else {
        dprintln!(
            leaf,
            "[LEAF_DELETE] k+1 not at next seg start, normal net_delta"
        );
        for s in idx.segments.iter_mut().skip(target_seg_idx + 1) {
            s.first_item_off = (s.first_item_off as isize + net_delta) as u16;
        }
    }

    // 4.5 清理空段: item_count 减到 0 的段应当从 segments 中移除.
    //     否则后续操作引用该段 first_item_off 时, 指向错位 (指向物理上其他段内部的 item,
    //     而该 item 的 shared 是相对前段的 prev_key, 不是段首应有的 shared=0).
    //     cp[0] 永远保留 (哨兵段), 即使变空也保留.
    if idx.segments[target_seg_idx].item_count == 0 && target_seg_idx > 0 {
        dprintln!(
            leaf,
            "[LEAF_DELETE] remove empty segment cp[{}]",
            target_seg_idx
        );
        idx.segments.remove(target_seg_idx);
    }

    // 4.6 pre_merge: 若 target_seg_idx 段 item_count < MIN_PER_CHECKPOINT 且有右邻, 合并.
    //     优先尝试 full merge (total <= MAX), 失败则尝试 steal/borrow (total > MAX).
    //     都不满足则保持现状 (left 段偏小, 但不破坏不变量).
    //
    //     注意: 如果上一段清理空段时把 target_seg_idx 移除了, target_seg_idx 已无效,
    //           不能再访问 idx.segments[target_seg_idx]. 改为基于 idx.segments.len() 判断.
    let effective_seg_idx = if target_seg_idx < idx.segments.len() {
        target_seg_idx
    } else {
        // 段已被移除, 段数 -1. 若段数 > 0, pre_merge 应该看新段尾 (即原 seg_idx-1) 的右邻.
        // 但更简单的策略: 若段数 >= 1 且最后一段 item_count < MIN, 让它走 pre_merge 流程.
        idx.segments.len().saturating_sub(1)
    };
    if effective_seg_idx < idx.segments.len()
        && idx.segments[effective_seg_idx].item_count < MIN_PER_CHECKPOINT
        && effective_seg_idx + 1 < idx.segments.len()
    {
        dprintln!(
            leaf,
            "[LEAF_DELETE] pre_merge candidate: seg_idx={} item_count={} has_right_neighbor=true",
            effective_seg_idx,
            idx.segments[effective_seg_idx].item_count
        );
        let merged =
            crate::index_merge::apply_pre_merge(page, &mut idx, effective_seg_idx, ItemKind::Leaf)?;
        dprintln!(leaf, "[LEAF_DELETE] pre_merge result: {}", merged);
        if !merged {
            // total > MAX: 尝试 steal/borrow. 借调后 left 达到 MIN, right 仍 > 0.
            let stolen = crate::index_merge::apply_pre_merge_steal(
                page,
                &mut idx,
                effective_seg_idx,
                ItemKind::Leaf,
            )?;
            dprintln!(leaf, "[LEAF_DELETE] pre_merge_steal result: {}", stolen);
        }
    }

    idx.key_count = page_key_count(page) as usize;
    idx.write_back(page)?;

    Ok(true)
}
