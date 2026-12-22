// Internal page 子模块：delete。
use crate::checkpoint::MIN_PER_CHECKPOINT;
use crate::error::PageError;
use crate::header::PageType;
use crate::header::page_free_off;
use crate::header::page_key_count;
use crate::header::page_set_free_off;
use crate::header::page_set_key_count;
use crate::header::page_type;
use crate::index::PageIndex;
use crate::item::ItemKind;
use crate::item::decode_item;
use crate::item::encode_internal_item;
use crate::ptr::InternalItemPtr;

/// 在 internal page 中按 key 删除 separator. 返回 true 表示找到并删除.
pub fn internal_delete(page: &mut [u8], key: &[u8]) -> Result<bool, PageError> {
    use crate::dprintln;

    if page_type(page) != PageType::Internal {
        return Err(PageError::InvalidPageType {
            expected: PageType::Internal,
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

    let mut idx = PageIndex::load(page, ItemKind::Internal)?;
    let seg_idx = idx.locate_segment(key);
    let seg = &idx.segments[seg_idx];
    let mut ptr = InternalItemPtr::new(page, seg.first_item_off as usize)?;
    if seg_idx == 0 && ptr.key().is_empty() {
        ptr = match ptr.next() {
            Ok(Some(p)) => p,
            _ => return Ok(false),
        };
    }

    // 段内顺序扫描找 target
    let mut target_off: Option<usize> = None;
    let mut target_n: usize = 0;
    if ptr.key() == key {
        target_off = Some(ptr.byte_offset());
        target_n = ptr.total_len();
    } else {
        let mut cur = ptr;
        while let Ok(Some(next)) = cur.next() {
            if next.key() == key {
                target_off = Some(next.byte_offset());
                target_n = next.total_len();
                break;
            }
            cur = next;
        }
    }
    let Some(target_off) = target_off else {
        return Ok(false);
    };
    // target_full_key = key (prev_key 历遍结束后, key 是 target 的 full key)
    let target_full_key = key.to_vec();

    // 预计算: target_seg_idx, k+1 是否是下一段段首
    let target_seg_idx = idx.find_segment_by_offset(target_off);
    let k1_orig_off = target_off + target_n;
    let k1_is_seg_start = target_seg_idx + 1 < idx.segments.len()
        && idx.segments[target_seg_idx + 1].first_item_off as usize == k1_orig_off;
    let target_was_seg_start = target_off == idx.segments[target_seg_idx].first_item_off as usize;
    dprintln!(
        internal,
        "[INTERNAL_DELETE] target_off={} target_n={} target_seg_idx={} k1_is_seg_start={} target_was_seg_start={}",
        target_off,
        target_n,
        target_seg_idx,
        k1_is_seg_start,
        target_was_seg_start
    );

    // 物理删除
    let free_off = page_free_off(page) as usize;
    page.copy_within(target_off + target_n..free_off, target_off);
    page_set_free_off(page, (free_off - target_n) as u16);
    page_set_key_count(page, page_key_count(page) - 1);

    // 物理删除后, 原来 k+1 的 prev_key 从 target 变成 target_prev_key.
    // 必须重写 k+1 的 shared_prefix_len, 否则 PageIndex 解析时会得到错位 key.
    //
    // 关键: 若 k+1 变成新 cp 段首 (k1_is_seg_start 或 target_was_seg_start),
    //      必须用 shared=0 编码 (cp 段首必须是 shared=0).
    let next_off = target_off;
    let mut k1_delta: isize = 0;
    let mut k1_full_key: Vec<u8> = Vec::new();
    if next_off < page_free_off(page) as usize {
        // 重新算 target-1 的 full key (作为 k+1 的新 prev_key)
        let new_prev_key = crate::leaf::reconstruct_key_before(page, next_off, ItemKind::Internal)?;
        // 解码 k+1
        let (k1_item, k1_old_n) = decode_item(page, next_off, ItemKind::Internal)?;
        dprintln!(
            internal,
            "[INTERNAL_DELETE] k1 decoded: shared={} unshared_len={} old_n={} child={}",
            k1_item.shared_prefix_len,
            k1_item.key_unshared_len,
            k1_old_n,
            k1_item.child_vpid
        );
        // k+1 的 full key 用**原 prev** (target 的 full key) 还原, 不是 new_prev_key.
        // 因为 k1_item 编码时 shared_prefix_len 是基于 target (旧 prev) 的.
        k1_full_key = k1_item.full_key(&target_full_key)?;
        dprintln!(
            internal,
            "[INTERNAL_DELETE] k1 full_key={:?} new_prev={:?} k1_is_seg_start={} target_was_seg_start={} target_seg_idx={} segments.len={}",
            String::from_utf8_lossy(&k1_full_key),
            String::from_utf8_lossy(&new_prev_key),
            k1_is_seg_start,
            target_was_seg_start,
            target_seg_idx,
            idx.segments.len()
        );
        // 决定 k+1 编码时的 prev_key:
        //   若 k+1 变新段首, 必须 shared=0.
        //   否则用 new_prev_key (target-1 的 full key).
        let k1_becomes_seg_start = k1_is_seg_start || target_was_seg_start;
        let prev_for_k1: Vec<u8> = if k1_becomes_seg_start {
            Vec::new()
        } else {
            new_prev_key.clone()
        };
        dprintln!(
            internal,
            "[INTERNAL_DELETE] prev_for_k1={:?} (k1_becomes_seg_start={})",
            String::from_utf8_lossy(&prev_for_k1),
            k1_becomes_seg_start
        );
        // 重新编码 k+1
        let mut buf = [0u8; 4096];
        let k1_new_n =
            encode_internal_item(&mut buf, &prev_for_k1, &k1_full_key, k1_item.child_vpid)?;
        dprintln!(
            internal,
            "[INTERNAL_DELETE] k1 new_n={} k1_old_n={} k1_delta={}",
            k1_new_n,
            k1_old_n,
            k1_new_n as isize - k1_old_n as isize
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

    // 更新 PageIndex:
    //    - 删除的 item 所在段 item_count -= 1
    //    - 后续段 first_item_off 加上 net_delta (delete -target_n, k+1 re-encode +k1_delta)
    dprintln!(
        internal,
        "[INTERNAL_DELETE] update idx: target_off={} target_n={} k1_delta={} net_delta={} target_seg_idx={}",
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
            internal,
            "[INTERNAL_DELETE] k+1 at next seg start, special-case cp[{}]",
            target_seg_idx + 1
        );
        idx.segments[target_seg_idx + 1].first_item_off =
            (idx.segments[target_seg_idx + 1].first_item_off as isize - target_n as isize) as u16;
        for s in idx.segments.iter_mut().skip(target_seg_idx + 2) {
            s.first_item_off = (s.first_item_off as isize + net_delta) as u16;
        }
    } else if target_was_seg_start {
        dprintln!(
            internal,
            "[INTERNAL_DELETE] target was seg start, k+1 becomes new head of cp[{}]",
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
            internal,
            "[INTERNAL_DELETE] k+1 not at next seg start, normal net_delta"
        );
        for s in idx.segments.iter_mut().skip(target_seg_idx + 1) {
            s.first_item_off = (s.first_item_off as isize + net_delta) as u16;
        }
    }

    // 清理空段
    if idx.segments[target_seg_idx].item_count == 0 && target_seg_idx > 0 {
        idx.segments.remove(target_seg_idx);
    }

    // pre_merge: 若 target_seg_idx 段 item_count < MIN 且有右邻, 合并或借调.
    //
    // 注意: 如果上一段清理空段时把 target_seg_idx 移除了, target_seg_idx 已无效,
    //       不能再访问 idx.segments[target_seg_idx]. 改为基于 idx.segments.len() 判断.
    let effective_seg_idx = if target_seg_idx < idx.segments.len() {
        target_seg_idx
    } else {
        idx.segments.len().saturating_sub(1)
    };
    if effective_seg_idx < idx.segments.len()
        && idx.segments[effective_seg_idx].item_count < MIN_PER_CHECKPOINT
        && effective_seg_idx + 1 < idx.segments.len()
    {
        dprintln!(
            internal,
            "[INTERNAL_DELETE] pre_merge candidate: seg_idx={} item_count={}",
            effective_seg_idx,
            idx.segments[effective_seg_idx].item_count
        );
        let merged = crate::index_merge::apply_pre_merge(
            page,
            &mut idx,
            effective_seg_idx,
            ItemKind::Internal,
        )?;
        dprintln!(internal, "[INTERNAL_DELETE] pre_merge result: {}", merged);
        if !merged {
            // total > MAX: 尝试 steal/borrow
            let stolen = crate::index_merge::apply_pre_merge_steal(
                page,
                &mut idx,
                effective_seg_idx,
                ItemKind::Internal,
            )?;
            dprintln!(
                internal,
                "[INTERNAL_DELETE] pre_merge_steal result: {}",
                stolen
            );
        }
    }

    idx.key_count = page_key_count(page) as usize;
    idx.write_back(page)?;

    Ok(true)
}
