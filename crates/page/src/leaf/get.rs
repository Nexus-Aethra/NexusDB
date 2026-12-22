// Leaf page 子模块：get。
use crate::dprintln;
use crate::error::PageError;
use crate::header::PAGE_HEADER_SIZE;
use crate::header::PageType;
use crate::header::page_check_magic;
use crate::header::page_free_off;
use crate::header::page_key_count;
use crate::header::page_type;
use crate::index::PageIndex;
use crate::item::ItemKind;
use crate::item::decode_item;
use crate::ptr::LeafItemPtr;

/// 读取 leaf page 中 key 对应的 value.
pub fn leaf_get(page: &[u8], key: &[u8]) -> Option<Vec<u8>> {
    leaf_get_with(page, key, |v| v.to_vec())
}

/// ⭐ 借用回调版 leaf_get: 命中时以 `&[u8]` 借用回调, 零 value 拷贝.
///
/// 热路径用 (存在性判定 / 前缀窥视 / 直接编码进回复帧), 避免
/// `leaf_get` 的整值 `to_vec` 物化.
pub fn leaf_get_with<R>(page: &[u8], key: &[u8], f: impl FnOnce(&[u8]) -> R) -> Option<R> {
    if page_type(page) != PageType::Leaf {
        return None;
    }
    if page_check_magic(page).is_err() {
        return None;
    }
    // 禁止查空 key: 哨兵专用
    if key.is_empty() {
        return None;
    }
    if page_key_count(page) == 0 {
        return None;
    }
    // 无分配段定位: 只解码 O(log segments) 个 checkpoint 段首 item.
    let (seg_idx, seg) = PageIndex::locate_segment_in_place(page, ItemKind::Leaf, key)?;
    dprintln!(
        leaf,
        "[LEAF_GET] key={:?} page_key_count={} seg_idx={}",
        std::str::from_utf8(key).unwrap_or("?"),
        page_key_count(page),
        seg_idx
    );
    let mut ptr = LeafItemPtr::new(page, seg.first_item_off as usize).ok()?;
    dprintln!(
        leaf,
        "[LEAF_GET] initial ptr off={} key={:?}",
        ptr.byte_offset(),
        std::str::from_utf8(ptr.key()).unwrap_or("?")
    );
    // ⭐ 审计 P2 (2026-10-17): 段内迭代次数按 `item_count` 界定, 不再用固定
    // 1000 步上限 — bulk split / 索引重建可产出单段 >1000 item 的大段, 旧
    // 实现在命中前就撞上限返回 None (假 miss → 静默丢数据). item_count 本身
    // 不可信 (损坏页) 时由 ptr.next() 的解码失败 / 边界检查兜底终止.
    let mut remaining = seg.item_count as usize;
    // cp[0] 段首是哨兵, 跳过 (哨兵占 item_count 的一个名额)
    if seg_idx == 0 && ptr.key().is_empty() {
        let next_ptr = ptr.next().ok()??;
        dprintln!(
            leaf,
            "[LEAF_GET] skip sentinel, next off={} key={:?}",
            next_ptr.byte_offset(),
            std::str::from_utf8(next_ptr.key()).unwrap_or("?")
        );
        ptr = next_ptr;
        remaining = remaining.saturating_sub(1);
    }
    loop {
        if remaining == 0 {
            // 段内已扫尽仍未命中 (key 不在本段 / 不存在)
            dprintln!(leaf, "[LEAF_GET] segment exhausted, return None");
            return None;
        }
        remaining -= 1;
        let cur_key = ptr.key();
        dprintln!(
            leaf,
            "[LEAF_GET] off={} key={:?} (looking for {:?})",
            ptr.byte_offset(),
            std::str::from_utf8(cur_key).unwrap_or("?"),
            std::str::from_utf8(key).unwrap_or("?")
        );
        if cur_key == key {
            return Some(f(ptr.value()));
        }
        if cur_key > key {
            dprintln!(leaf, "[LEAF_GET] cur_key > key, return None");
            return None;
        }
        if remaining == 0 {
            // 段内最后一项已比对过, 无需再推进
            dprintln!(leaf, "[LEAF_GET] last item in segment, return None");
            return None;
        }
        match ptr.next().ok()? {
            Some(p) => ptr = p,
            None => {
                dprintln!(leaf, "[LEAF_GET] next is None, return None");
                return None;
            }
        }
    }
}

/// ⭐ Phase R: 从 `start` 开始顺序扫描 leaf 内 `key >= start` 的全部 item.
///
/// 每命中一项以 `(key, value)` 借用回调 (零拷贝); 回调返回
/// `ControlFlow::Break` 立即停止并上传 (供 limit / 前缀越界早停).
/// 返回 `Break` 表示扫描被中断, `Continue` 表示本 leaf 扫尽.
///
/// **按 segment 逐段迭代** (段间有序、段内 `item_count` 界定), 不依赖
/// `next()` 跨段, 与物理布局无关; 跳过哨兵 (seg0 空 key).
pub fn leaf_scan_from<F: FnMut(&[u8], &[u8]) -> core::ops::ControlFlow<()>>(
    page: &[u8],
    start: &[u8],
    f: &mut F,
) -> core::ops::ControlFlow<()> {
    use core::ops::ControlFlow;
    if page_type(page) != PageType::Leaf || page_check_magic(page).is_err() {
        return ControlFlow::Continue(());
    }
    if page_key_count(page) == 0 {
        return ControlFlow::Continue(());
    }
    let Ok(idx) = PageIndex::load(page, ItemKind::Leaf) else {
        return ControlFlow::Continue(());
    };
    if idx.segments.is_empty() {
        return ControlFlow::Continue(());
    }
    // start 非空 → 从其所在段开始 (更早的段全 < start); 空 → 从 seg0.
    let start_seg = if start.is_empty() {
        0
    } else {
        idx.locate_segment(start)
    };
    for (seg_idx, seg) in idx.segments.iter().enumerate().skip(start_seg) {
        let Ok(mut ptr) = LeafItemPtr::new(page, seg.first_item_off as usize) else {
            return ControlFlow::Continue(());
        };
        for item_i in 0..seg.item_count {
            let cur_key = ptr.key();
            // seg0 item0 是哨兵 (空 key), 跳过
            let is_sentinel = seg_idx == 0 && item_i == 0 && cur_key.is_empty();
            if !is_sentinel
                && cur_key >= start
                && let ControlFlow::Break(()) = f(cur_key, ptr.value())
            {
                return ControlFlow::Break(());
            }
            // 非末项才推进
            if item_i + 1 < seg.item_count {
                match ptr.next() {
                    Ok(Some(p)) => ptr = p,
                    _ => break,
                }
            }
        }
    }
    ControlFlow::Continue(())
}

/// 重建 page 中 off 之前一个 item 的完整 key.
/// 从 PAGE_HEADER_SIZE 开始顺序解码到 off.
pub(crate) fn reconstruct_key_before(
    page: &[u8],
    off: usize,
    kind: ItemKind,
) -> Result<Vec<u8>, PageError> {
    dprintln!(
        leaf,
        "[RECONSTRUCT] called off={} free_off={}",
        off,
        page_free_off(page)
    );
    let mut prev_key: Vec<u8> = Vec::new();
    let mut cur_off = PAGE_HEADER_SIZE;
    let mut result = Vec::new();
    while cur_off < off {
        let (item, n) = decode_item(page, cur_off, kind)?;
        result = item.full_key(&prev_key)?;
        prev_key = result.clone();
        cur_off += n;
    }
    Ok(result)
}
