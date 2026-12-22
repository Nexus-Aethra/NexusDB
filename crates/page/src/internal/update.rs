// Internal page 子模块：update。
use crate::checkpoint::checkpoint_area_size;
use crate::error::PageError;
use crate::header::PAGE_FOOTER_SIZE;
use crate::header::PageType;
use crate::header::page_free_off;
use crate::header::page_key_count;
use crate::header::page_set_free_off;
use crate::header::page_type;
use crate::index::PageIndex;
use crate::item::ItemKind;
use crate::item::decode_item;
use crate::item::encode_internal_item;
use crate::ptr::InternalItemPtr;

// ===== internal_push_back: 在 ptr 后插入新 separator =====

/// 在 `insert_off` 之后插入 `(sep_key, child_vpid)`.
///
/// - `prev_key`: ptr 指向的 item 的完整 key
/// - `insert_off`: 插入位置 = ptr.off + ptr.total_len()
/// - `seg_idx`: prev_ptr 所在的段 (由调用方传入, 因为 insert_off 可能恰好等于
///   cp[N+1].first_item_off, 此时不能直接用 insert_off 找段)
///
/// 逻辑与 `leaf_push_back` 相同, 区别:
/// - 使用 `encode_internal_item` (无 value, 有 child_vpid)
pub fn internal_push_back(
    page: &mut [u8],
    idx: &mut PageIndex,
    prev_key: &[u8],
    insert_off: usize,
    sep_key: &[u8],
    child_vpid: u64,
    seg_idx: usize,
) -> Result<(), PageError> {
    let free_off_before = page_free_off(page) as usize;

    // Step 1: 编码新 item
    let mut buf_new = [0u8; 4096];
    let new_n = encode_internal_item(&mut buf_new, prev_key, sep_key, child_vpid)?;

    // Step 2: 预解码 k+1
    let k1_off_orig = insert_off;
    let mut k1_buf = [0u8; 4096];
    let mut k1_new_n = 0usize;
    let mut k1_delta = 0isize;

    if k1_off_orig < free_off_before {
        let (k1_item, k1_old_n) = decode_item(page, k1_off_orig, ItemKind::Internal)?;
        if k1_item.shared_prefix_len > 0 {
            let k1_full_key = k1_item.full_key(prev_key)?;
            k1_new_n =
                encode_internal_item(&mut k1_buf, sep_key, &k1_full_key, k1_item.child_vpid)?;
            k1_delta = k1_new_n as isize - k1_old_n as isize;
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

    // Step 4: 大块后移
    page.copy_within(insert_off..free_off_before, insert_off + new_n);
    page_set_free_off(page, (free_off_before + new_n) as u16);

    // Step 5: 写入新 item
    page[insert_off..insert_off + new_n].copy_from_slice(&buf_new[..new_n]);

    // Step 6: 重写 k+1
    if k1_delta != 0 {
        let k1_off = insert_off + new_n;
        let k1_old_n = (k1_new_n as isize - k1_delta) as usize;
        let current_free = page_free_off(page) as usize;
        page.copy_within(k1_off + k1_old_n..current_free, k1_off + k1_new_n);
        page_set_free_off(page, (current_free as isize + k1_delta) as u16);
        page[k1_off..k1_off + k1_new_n].copy_from_slice(&k1_buf[..k1_new_n]);
    } else if k1_new_n > 0 {
        page[insert_off + new_n..insert_off + new_n + k1_new_n]
            .copy_from_slice(&k1_buf[..k1_new_n]);
    }

    // Step 7: 增量更新 PageIndex
    idx.segments[seg_idx].item_count += 1;
    // total_delta 是 isize, 不能直接 `as u16` (负数会 wrap 到 65535+).
    debug_assert!(
        total_delta >= 0,
        "internal_push_back total_delta must be >= 0, got {}",
        total_delta
    );
    if total_delta < 0 {
        panic!(
            "internal_push_back: unexpected negative total_delta={} (new_n={} k1_delta={})",
            total_delta, new_n, k1_delta
        );
    }
    let _total_delta_u16: u16 = total_delta
        .try_into()
        .expect("internal_push_back: total_delta overflows u16");
    for seg in idx.segments.iter_mut().skip(seg_idx + 1) {
        let new_off = (seg.first_item_off as isize)
            .checked_add(total_delta)
            .and_then(|v| u16::try_from(v).ok())
            .unwrap_or_else(|| {
                panic!(
                    "internal_push_back: first_item_off overflow: old={} delta={}",
                    seg.first_item_off, total_delta
                )
            });
        seg.first_item_off = new_off;
    }
    idx.key_count += 1;

    Ok(())
}

/// 更新 internal page 中 separator key 对应的 child_vpid. 返回 Ok(true) 表示成功, Ok(false) 表示不存在.
///
/// 与 `leaf_update` 对称: 只替换 child_vpid 字节 (固定 8B), shared + key 都不变.
/// - new_child_vpid == old: 就地 8B 覆盖 (最常见, 完全零额外操作)
/// - new_child_vpid != old 但 prev_key 不变 → shared/key 字节不变, 只换 8B
///
/// # 流程
/// 1. locate_segment + 段内 next 找 target item (复用 internal_delete 的扫描方式)
/// 2. 取 prev_key (= target 之前 item 的 full key)
/// 3. 计算 new_n = encode_internal_item(prev_key, key, new_child_vpid)
/// 4. 若 new_n == old_n (固定 13B for normal keys): 就地 8B 替换 child_vpid. 否则需 shift (极少见,
///    只在 shared + key_unshared 字节数变化时发生, 而 separator key 字节不变时 shared/key 字节数也不变).
pub fn internal_update(
    page: &mut [u8],
    key: &[u8],
    new_child_vpid: u64,
) -> Result<bool, PageError> {
    use crate::dprintln;
    use crate::item::decode_item;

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

    // 顺序扫描找 target
    let mut prev_ptr = ptr.clone();
    loop {
        if ptr.key() == key {
            break;
        }
        let cur = match ptr.next() {
            Ok(Some(p)) => p,
            _ => return Ok(false),
        };
        prev_ptr = ptr;
        ptr = cur;
    }

    let old_off = ptr.byte_offset();
    let old_n = ptr.total_len();
    // ⭐ 2026-10-17 (审计 P2, 对齐 leaf.rs:932-936 的 2026-07-26 修复):
    // target 恰好是段首 item 时 (seg_idx > 0, 扫描第一个就命中), prev_ptr 仍是
    // target 自身 → prev_key == key → 重编码后 shared = key.len(), **破坏段首
    // shared=0 自包含不变量** (PageIndex::load / InternalItemPtr::new 随后
    // 对该段首的解析会错). 段首的编码语义 prev 必须视为空 (shared=0),
    // 与原 encoding 一致.
    let prev_key = if prev_ptr.byte_offset() == old_off {
        Vec::new()
    } else {
        prev_ptr.key().to_vec()
    };

    // 计算新 item 字节数. prev_key 不变, key 不变, child_vpid 字节固定 8B,
    // 所以 new_n 通常 == old_n (除非 shared/key_unshared 字节数变化, 极少见).
    let mut new_buf = [0u8; 4096];
    let new_n = encode_internal_item(&mut new_buf, &prev_key, key, new_child_vpid)?;
    let free_off_before = page_free_off(page) as usize;

    if new_n == old_n {
        // 快路径: 直接覆盖整个 item 字节 (主要是 8B child_vpid 不同)
        dprintln!(
            internal,
            "[INTERNAL_UPDATE] in-place at off={} new_vpid={}",
            old_off,
            new_child_vpid
        );
        page[old_off..old_off + new_n].copy_from_slice(&new_buf[..new_n]);
        // PageIndex 不变
    } else {
        // 慢路径: new_n != old_n (key 长度跨越 shared 边界), shift + 重写
        let delta = new_n as isize - old_n as isize;
        dprintln!(
            internal,
            "[INTERNAL_UPDATE] shift at off={} old_n={} new_n={} delta={}",
            old_off,
            old_n,
            new_n,
            delta
        );
        page.copy_within(old_off + old_n..free_off_before, old_off + new_n);
        page_set_free_off(page, (free_off_before as isize + delta) as u16);
        page[old_off..old_off + new_n].copy_from_slice(&new_buf[..new_n]);
        // k+1 的 prev_key 不变, shared 不变, 不需重写
        let target_seg_idx = idx.find_segment_by_offset(old_off);
        for seg in idx.segments.iter_mut().skip(target_seg_idx + 1) {
            let new_off = (seg.first_item_off as isize + delta) as u16;
            seg.first_item_off = new_off;
        }
        idx.write_back(page)?;
    }

    // verify: 重新 decode 应得到新 child_vpid
    let (item, _) = decode_item(page, old_off, ItemKind::Internal)?;
    debug_assert_eq!(
        item.child_vpid, new_child_vpid,
        "internal_update: child_vpid mismatch after copy"
    );
    Ok(true)
}
