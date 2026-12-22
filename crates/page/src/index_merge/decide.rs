use crate::error::PageError;
use crate::index::PageIndex;

pub fn pre_merge_segment(idx: &mut PageIndex, seg_idx: usize) -> Result<bool, PageError> {
    use crate::checkpoint::{MAX_PER_CHECKPOINT, MIN_PER_CHECKPOINT};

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
        // total > 32: 不能直接合并, 调用方应改用 borrow
        return Ok(false);
    }

    // 直接合并: 左段吸收右段
    idx.segments[seg_idx].item_count = total;
    idx.segments.remove(seg_idx + 1);

    Ok(true)
}

/// 预借调 (steal/rebalance) segments[seg_idx] ← segments[seg_idx+1]:
/// 当 seg.item_count < MIN_PER_CHECKPOINT 且 right 段足够大 (total > MAX) 时调用.
///
/// 逻辑层面只更新 item_count. 物理层面 (apply_pre_merge_steal) 还需重写新右段首
/// 的 shared_prefix_len=0 并移动后续 bytes.
///
/// 流程:
/// 1. 检查 left < MIN, has_right_neighbor, right_count > need
/// 2. left.item_count = MIN, right.item_count -= need
// ⭐ 审计 P3: 显式标注 dead_code (取代 crate 级 #![allow(dead_code)] 豁免) —
// steal (向邻居借项) 合并策略的逻辑版, 尚未接线到 storage; 与
// `pre_merge_segment` 成对保留, 便于后续启用.
#[allow(dead_code)]
pub fn pre_merge_segment_steal(idx: &mut PageIndex, seg_idx: usize) -> Result<bool, PageError> {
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
    if (right_count as usize) <= need {
        return Ok(false);
    }
    // 借调
    idx.segments[seg_idx].item_count = left_count + need as u16;
    idx.segments[seg_idx + 1].item_count = right_count - need as u16;
    Ok(true)
}
