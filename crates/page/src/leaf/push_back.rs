// Leaf page 子模块：push_back。
use crate::checkpoint::checkpoint_area_size;
use crate::dprintln;
use crate::error::PageError;
use crate::header::PAGE_FOOTER_SIZE;
use crate::header::page_free_off;
use crate::header::page_set_free_off;
use crate::index::PageIndex;
use crate::item::ItemKind;
use crate::item::decode_item;
use crate::item::encode_leaf_item;

pub fn leaf_push_back(
    page: &mut [u8],
    idx: &mut PageIndex,
    prev_key: &[u8],
    insert_off: usize,
    key: &[u8],
    value: &[u8],
    seg_idx: usize,
) -> Result<(), PageError> {
    let free_off_before = page_free_off(page) as usize;

    // Step 1: 编码新 item
    let mut buf_new = [0u8; 4096];
    let new_n = encode_leaf_item(&mut buf_new, prev_key, key, value)?;

    // Step 2: 预解码 k+1 (仍在原位置, 尚未 shift)
    let k1_off_orig = insert_off; // k+1 在原 page 中的位置
    let mut k1_buf = [0u8; 4096];
    let mut k1_new_n = 0usize;
    let mut k1_delta = 0isize;

    if k1_off_orig < free_off_before {
        let (k1_item, k1_old_n) = decode_item(page, k1_off_orig, ItemKind::Leaf)?;
        dprintln!(
            leaf,
            "[LEAF_PUSH_BACK] k+1 at off={} shared={} key_unshared_len={} value_len={} old_n={} prev_key={:?}",
            k1_off_orig,
            k1_item.shared_prefix_len,
            k1_item.key_unshared_len,
            k1_item.value_len,
            k1_old_n,
            String::from_utf8_lossy(prev_key)
        );
        if k1_item.shared_prefix_len > 0 {
            // k+1 的 full key 用旧 prev_key 还原
            let k1_full_key = k1_item.full_key(prev_key)?;
            dprintln!(
                leaf,
                "[LEAF_PUSH_BACK]   k1_full_key={:?} (re-encoded with new prev={:?})",
                String::from_utf8_lossy(&k1_full_key),
                String::from_utf8_lossy(key)
            );
            k1_new_n = encode_leaf_item(&mut k1_buf, key, &k1_full_key, k1_item.value)?;
            k1_delta = k1_new_n as isize - k1_old_n as isize;
            dprintln!(
                leaf,
                "[LEAF_PUSH_BACK]   k1 new_n={} delta={}",
                k1_new_n,
                k1_delta
            );
        }
    }

    // Step 3: 检查空间
    let total_delta = new_n as isize + k1_delta;
    let new_free = (free_off_before as isize + total_delta) as usize;
    let cp_size = checkpoint_area_size(idx.segments.len());
    if new_free + cp_size + PAGE_FOOTER_SIZE > page.len() {
        return Err(PageError::PageFull);
    }

    // 注: seg_idx 由调用方传入 (prev_ptr 所在的段), 不在这里重算.
    //     边界情况下 insert_off == seg[N+1].first_item_off, 新 item 物理上扩展 seg[N].

    // Step 4: 大块后移 new_n
    page.copy_within(insert_off..free_off_before, insert_off + new_n);
    page_set_free_off(page, (free_off_before + new_n) as u16);

    // Step 5: 写入新 item
    page[insert_off..insert_off + new_n].copy_from_slice(&buf_new[..new_n]);

    // Step 6: 重写 k+1 (已移至 insert_off + new_n)
    if k1_delta != 0 {
        let k1_off = insert_off + new_n;
        let k1_old_n = (k1_new_n as isize - k1_delta) as usize;
        let current_free = page_free_off(page) as usize;
        page.copy_within(k1_off + k1_old_n..current_free, k1_off + k1_new_n);
        page_set_free_off(page, (current_free as isize + k1_delta) as u16);
        page[k1_off..k1_off + k1_new_n].copy_from_slice(&k1_buf[..k1_new_n]);
    } else if k1_new_n > 0 {
        // k1_delta == 0, 直接覆盖
        page[insert_off + new_n..insert_off + new_n + k1_new_n]
            .copy_from_slice(&k1_buf[..k1_new_n]);
    }

    // Step 7: 增量更新 PageIndex
    idx.segments[seg_idx].item_count += 1;
    // total_delta 是 isize (k+1 重编码后可能缩短, push_back 中也可能因重编码而缩短).
    // 不能直接 `as u16` (负数会 wrap 到 65535+).
    // 也不能用 wrapping_add, 那会让 first_item_off wrap 出非法地址.
    // 改为 checked_add: 负数 / overflow 都返回 None, 我们直接 panic, 以便定位 bug.
    //
    // **关键洞察**: k+1 在当前段 (seg[N]) 内部, 不在 seg[N+1] 中.
    // 后续所有段 (包括 seg[N+1..]) 都要应用 total_delta = new_n + k1_delta.
    debug_assert!(
        total_delta >= 0,
        "leaf_push_back total_delta must be >= 0, got {}",
        total_delta
    );
    if total_delta < 0 {
        panic!(
            "leaf_push_back: unexpected negative total_delta={} (new_n={} k1_delta={})",
            total_delta, new_n, k1_delta
        );
    }
    let _total_delta_u16: u16 = total_delta
        .try_into()
        .expect("leaf_push_back: total_delta overflows u16");
    for seg in idx.segments.iter_mut().skip(seg_idx + 1) {
        let new_off = (seg.first_item_off as isize)
            .checked_add(total_delta)
            .and_then(|v| u16::try_from(v).ok())
            .unwrap_or_else(|| {
                panic!(
                    "leaf_push_back: first_item_off overflow: old={} delta={}",
                    seg.first_item_off, total_delta
                )
            });
        seg.first_item_off = new_off;
    }
    idx.key_count += 1;

    Ok(())
}
