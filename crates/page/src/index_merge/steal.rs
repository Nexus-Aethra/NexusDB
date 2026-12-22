use crate::dprintln;

use crate::error::PageError;
use crate::header::{page_free_off, page_set_free_off};
use crate::index::PageIndex;
use crate::item::{ItemKind, decode_item, encode_internal_item, encode_leaf_item};

/// 物理借调 (steal/rebalance) segments[seg_idx] ← segments[seg_idx+1]:
/// 当 seg.item_count < MIN_PER_CHECKPOINT 且 total > MAX_PER_CHECKPOINT 时调用.
///
/// 这是 `apply_pre_merge` 的兄弟函数: 不能直接合并 (会超过 MAX), 但也不能放任 left 段
/// 太小 (会拖慢 locate_segment). 因此从右段头部"借" `need = MIN - left_count` 个 items
/// 到左段尾部, 使左段达到 MIN. 借调后左右都不超 MAX (因为 total > MAX ⟹ right - need
/// > MAX - MIN, 仍然够大).
///
/// # 关键观察: 字节变化最小
///
/// - **被借到左段的 items** (old right[0..need]): 物理上**不动**, 字节不变. 它们的
///   shared_prefix_len 原本基于"右段前一个 item 的 full key"编码, 借调后基于"左段
///   最后一个 item 的 full key" (left_last_key). 但因为这是它们的**同一个**前一个 item
///   (old left[L-1] == old right[-1], 即 left_last_key), prev_key 没变, 编码仍正确.
///
/// - **新右段首** (old right[need]): **必须重编码为 shared=0** (它是 cp 段头, PageIndex::load
///   要求段首 shared=0). prev_key 仍不变, 但需要把 shared 强制置 0 并写完整 key.
///
/// - **新右段后续** (old right[need+1..]): 物理上**整体平移** by delta, 字节不变.
///   它们原本就基于"右段前一个 item"编码, 借调后还是基于"右段前一个 item" (只是现在
///   是 new right[0]), prev_key 没变, 编码仍正确.
///
/// # 流程
/// 1. 检查: left < MIN, has_right_neighbor, right_count > need (即 right 借出后仍 > 0)
/// 2. 顺序扫描右段 need 个 items, 找到 new_split_off (= old right[need] 的位置)
/// 3. 解码 new_split_off 处的 item (= 新右段首) 并用 shared=0 重编码, 得 new_n_0
/// 4. 移动 old right[need+1..] by delta = new_n_0 - old_n_0
/// 5. 写 new right[0] at new_split_off
/// 6. 更新 free_off += delta
/// 7. 更新 PageIndex: left.item_count = MIN, right.item_count -= need,
///    right.first_item_off = new_split_off, right.first_full_key = new full key,
///    后续段 first_item_off += delta
///
/// # 调用方
/// 由 `leaf_delete` / `internal_delete` 在 `apply_pre_merge` 返回 false 时调用.
pub fn apply_pre_merge_steal(
    page: &mut [u8],
    idx: &mut PageIndex,
    seg_idx: usize,
    kind: ItemKind,
) -> Result<bool, PageError> {
    use crate::checkpoint::MIN_PER_CHECKPOINT;

    if seg_idx + 1 >= idx.segments.len() {
        return Ok(false);
    }
    let left_count = idx.segments[seg_idx].item_count;
    if left_count >= MIN_PER_CHECKPOINT {
        return Ok(false);
    }
    let right_count = idx.segments[seg_idx + 1].item_count;
    let need = (MIN_PER_CHECKPOINT - left_count) as usize;
    // need = MIN - left; if right <= need 则借出会清空右段, 应该走 full merge (total < MAX 情形).
    // 实际: total > MAX 时, right - need = total - MIN > MAX - MIN = 24 >= MIN, 不可能触发此分支.
    if (right_count as usize) <= need {
        return Ok(false);
    }

    let left_first_off = idx.segments[seg_idx].first_item_off as usize;
    let right_first_off = idx.segments[seg_idx + 1].first_item_off as usize;
    let free_off_before = page_free_off(page) as usize;

    // 1. 顺序扫描左段, 还原 prev_key (= left_last_key, 也是 right[0] 的 prev_key)
    let mut cur = left_first_off;
    let mut prev_key: Vec<u8> = Vec::new();
    while cur < right_first_off {
        let (item, n) = decode_item(page, cur, kind)?;
        let full = item.full_key(&prev_key)?;
        prev_key = full;
        cur += n;
    }
    // cur == right_first_off, prev_key = left_last_key

    // 2. 扫描右段 need 个 items, 找 new_split_off (= old right[need] 的位置)
    //
    // **重要**: 必须用 right_segment_end 作为右段边界, 否则会跨段读后续段的 items.
    let right_segment_end: usize = if seg_idx + 2 < idx.segments.len() {
        idx.segments[seg_idx + 2].first_item_off as usize
    } else {
        free_off_before
    };
    let mut stolen: usize = 0;
    while stolen < need && cur < right_segment_end {
        let (item, n) = decode_item(page, cur, kind)?;
        let full = item.full_key(&prev_key)?;
        prev_key = full;
        cur += n;
        stolen += 1;
    }
    if stolen < need {
        // 防御: 实际右段 item 数比 right_count 少, 异常. 不做借调.
        return Ok(false);
    }
    let new_split_off = cur;
    // prev_key 现在是 old right[need] 的 full key (= 新右段首的 full key)

    // 3. 解码 new_split_off 处的 item 并用 shared=0 重编码
    let (boundary_item, old_n_0) = decode_item(page, new_split_off, kind)?;
    let boundary_full_key = boundary_item.full_key(&prev_key)?;
    let mut buf = [0u8; 4096];
    let new_n_0 = match kind {
        ItemKind::Leaf => encode_leaf_item(&mut buf, &[], &boundary_full_key, boundary_item.value)?,
        ItemKind::Internal => {
            encode_internal_item(&mut buf, &[], &boundary_full_key, boundary_item.child_vpid)?
        }
    };
    let delta = new_n_0 as isize - old_n_0 as isize;
    dprintln!(
        index,
        "[APPLY_PRE_MERGE_STEAL] seg_idx={} left_count={} right_count={} need={} \
         new_split_off={} old_n_0={} new_n_0={} delta={} boundary_key={:?} free_off_before={}",
        seg_idx,
        left_count,
        right_count,
        need,
        new_split_off,
        old_n_0,
        new_n_0,
        delta,
        String::from_utf8_lossy(&boundary_full_key),
        free_off_before
    );

    // 4. 移动 old right[need+1..] by delta (src 和 dst 可能重叠, copy_within memmove 语义)
    if delta != 0 {
        let src_start = new_split_off + old_n_0;
        let src_end = free_off_before;
        let dst_start = (new_split_off as isize + new_n_0 as isize) as usize;
        page.copy_within(src_start..src_end, dst_start);
    }

    // 5. 写新 right[0] (shared=0) at new_split_off
    page[new_split_off..new_split_off + new_n_0].copy_from_slice(&buf[..new_n_0]);

    // 6. 更新 free_off
    if delta != 0 {
        page_set_free_off(page, (free_off_before as isize + delta) as u16);
    }

    // 7. 更新 PageIndex
    idx.segments[seg_idx].item_count = left_count + need as u16;
    idx.segments[seg_idx + 1].item_count = right_count - need as u16;
    idx.segments[seg_idx + 1].first_item_off = new_split_off as u16;
    idx.segments[seg_idx + 1].first_full_key = boundary_full_key;
    if delta != 0 {
        // 后续段 (原 seg_idx+2..) 物理上平移了 delta 字节
        for s in idx.segments.iter_mut().skip(seg_idx + 2) {
            s.first_item_off = (s.first_item_off as isize + delta) as u16;
        }
    }

    Ok(true)
}
