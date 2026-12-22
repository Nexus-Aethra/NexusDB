use crate::dprintln;

use crate::error::PageError;
use crate::index::PageIndex;
use crate::item::{ItemKind, decode_item, encode_internal_item, encode_leaf_item};

/// 物理合并 segments[seg_idx] 与 segments[seg_idx+1]:
/// 当 seg.item_count < MIN_PER_CHECKPOINT (8) 且 total <= MAX 时调用.
///
/// 这是 pre_merge_segment 的物理版本: 不仅更新 PageIndex, 还重新 prefix-compress 右段
/// 的 items (使用左段最后一个 item 的 full key 作为新 prev_key) 并移动字节.
///
/// # 流程
/// 1. 检查 pre_merge_segment 条件: left_count < MIN && total <= MAX && has_right_neighbor
/// 2. 找到左段最后一个 item 的 full key (新 prev_key)
/// 3. 解码右段所有 items 到内存 vec
/// 4. **先**移动后续段 (如果有) by delta = new_right_total_n - right_total_n (向后或向前)
/// 5. 用新 prev_key 重新 prefix-compress 右段 items 写入 (从 right_first_off 开始)
/// 6. 更新 free_off
/// 7. 更新 PageIndex: left.item_count += right.item_count, 删除 right 段,
///    后续段的 first_item_off += delta
///
/// # 调用方
/// 由 `leaf_delete` / `internal_delete` 在物理删除 + k+1 重写后, write_back 之前调用.
/// 若返回 Ok(false) (不满足合并条件), 不做任何事, 调用方继续原流程.
///
/// # 性能
/// O(右段 item 数) ≤ O(32). 解码右段 + 重 prefix-compress, 不触碰左段字节.
pub fn apply_pre_merge(
    page: &mut [u8],
    idx: &mut PageIndex,
    seg_idx: usize,
    kind: ItemKind,
) -> Result<bool, PageError> {
    use crate::checkpoint::{MAX_PER_CHECKPOINT, MIN_PER_CHECKPOINT};
    use crate::header::{page_free_off, page_set_free_off};

    if seg_idx + 1 >= idx.segments.len() {
        return Ok(false);
    }
    let left_count = idx.segments[seg_idx].item_count;
    if left_count >= MIN_PER_CHECKPOINT {
        return Ok(false);
    }
    let right_count = idx.segments[seg_idx + 1].item_count;
    let total = left_count + right_count;
    if total > MAX_PER_CHECKPOINT {
        return Ok(false);
    }

    let left_first_off = idx.segments[seg_idx].first_item_off as usize;
    let right_first_off = idx.segments[seg_idx + 1].first_item_off as usize;
    let free_off_before = page_free_off(page) as usize;
    // **重要**: 右段的实际结束位置 = 下一段段首 OR page free_off (若无下一段).
    // 不能用 free_off_before 作为右段边界, 否则会把后续段的 bytes 也当成右段
    // 的一部分, 导致后续段被覆盖. 这是修复的 root cause.
    let right_segment_end: usize = if seg_idx + 2 < idx.segments.len() {
        idx.segments[seg_idx + 2].first_item_off as usize
    } else {
        free_off_before
    };

    // 1. 找左段最后一个 item 的 full key (新 prev_key for right segment)
    let mut cur_off = left_first_off;
    let mut prev_key: Vec<u8> = Vec::new();
    let mut left_last_key: Vec<u8> = Vec::new();
    while cur_off < right_first_off {
        let (item, n) = decode_item(page, cur_off, kind)?;
        let full = item.full_key(&prev_key)?;
        prev_key = full.clone();
        left_last_key = full;
        cur_off += n;
    }

    // 2. 解码右段所有 items 到内存 vec (用 page 中已有的 prev_key 作为基准)
    let mut right_items: Vec<(Vec<u8>, Vec<u8>, u64, usize)> =
        Vec::with_capacity(right_count as usize);
    let mut cur = right_first_off;
    while cur < right_segment_end {
        let (item, n) = decode_item(page, cur, kind)?;
        let full = item.full_key(&prev_key)?;
        right_items.push((full.clone(), item.value.to_vec(), item.child_vpid, n));
        prev_key = full;
        cur += n;
    }
    let right_total_n = right_segment_end - right_first_off;

    // 3. 计算 new_right_total_n (用 left_last_key 作新 prev_key 重 prefix-compress)
    let mut new_right_total_n: usize = 0;
    {
        let mut new_prev_key = left_last_key.clone();
        for (full_key, value, child_vpid, _old_n) in &right_items {
            let mut buf = [0u8; 4096];
            let n = match kind {
                ItemKind::Leaf => encode_leaf_item(&mut buf, &new_prev_key, full_key, value)?,
                ItemKind::Internal => {
                    encode_internal_item(&mut buf, &new_prev_key, full_key, *child_vpid)?
                }
            };
            new_right_total_n += n;
            new_prev_key = full_key.clone();
        }
    }
    let delta = new_right_total_n as isize - right_total_n as isize;
    dprintln!(
        index,
        "[APPLY_PRE_MERGE] seg_idx={} left_count={} right_count={} right_first_off={} old_right_n={} new_right_n={} delta={} free_off_before={}",
        seg_idx,
        left_count,
        right_count,
        right_first_off,
        right_total_n,
        new_right_total_n,
        delta,
        free_off_before
    );

    // 4. 先移动后续段 (如果有, 即 seg_idx + 2), by delta. (PageIndex 中移除 right 段后, 这些变成 seg_idx+1..)
    //    src = [right_segment_end, free_off_before) (后续段原始位置)
    //    dst = [right_first_off + new_right_total_n, ...) (后续段新位置)
    if delta != 0 && right_segment_end < free_off_before {
        page.copy_within(
            right_segment_end..free_off_before,
            right_first_off + new_right_total_n,
        );
    }

    // 5. 写新右段 (从 right_first_off 开始)
    let mut write_off = right_first_off;
    let mut new_prev_key = left_last_key.clone();
    for (full_key, value, child_vpid, _old_n) in &right_items {
        let mut buf = [0u8; 4096];
        let n = match kind {
            ItemKind::Leaf => encode_leaf_item(&mut buf, &new_prev_key, full_key, value)?,
            ItemKind::Internal => {
                encode_internal_item(&mut buf, &new_prev_key, full_key, *child_vpid)?
            }
        };
        page[write_off..write_off + n].copy_from_slice(&buf[..n]);
        write_off += n;
        new_prev_key = full_key.clone();
    }
    let new_free_off = if delta != 0 {
        // 移动后续段后的 free_off
        (free_off_before as isize + delta) as usize
    } else {
        write_off
    };
    page_set_free_off(page, new_free_off as u16);

    // 6. 更新 PageIndex
    idx.segments[seg_idx].item_count = total;
    idx.segments.remove(seg_idx + 1);
    if delta != 0 {
        // 后续段 (原 seg_idx+2, 现在 seg_idx+1..) first_item_off += delta
        for s in idx.segments.iter_mut().skip(seg_idx + 1) {
            s.first_item_off = (s.first_item_off as isize + delta) as u16;
        }
    }

    Ok(true)
}
