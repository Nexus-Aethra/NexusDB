// Leaf page 子模块：insert。
use super::*;
use crate::checkpoint::MAX_PER_CHECKPOINT;
use crate::dprintln;
use crate::error::PageError;
use crate::header::PAGE_FOOTER_SIZE;
use crate::header::PageType;
use crate::header::page_free_off;
use crate::header::page_key_count;
use crate::header::page_type;
use crate::index::PageIndex;
use crate::index::pre_split_segment;
use crate::item::ItemKind;
use crate::ptr::LeafItemPtr;

/// 在 leaf page 中插入 (key, value).
///
/// 返回 `Ok(())` 表示成功, `Err(PageError::PageFull)` 表示空间不足.
pub fn leaf_insert(page: &mut [u8], key: &[u8], value: &[u8]) -> Result<(), PageError> {
    if page_type(page) != PageType::Leaf {
        return Err(PageError::InvalidPageType {
            expected: PageType::Leaf,
            got: page_type(page),
        });
    }
    // 禁止空 key: 空 key 保留给哨兵 (item 0). 用户不应该插入.
    if key.is_empty() {
        return Err(PageError::ItemDecode(
            "empty key is reserved for sentinel".into(),
        ));
    }

    // 0. 空 page: 先初始化哨兵
    if page_key_count(page) == 0 {
        dprintln!(leaf, "[LEAF_INSERT] init_sentinel");
        init_sentinel(page)?;
    }

    let mut idx = PageIndex::load(page, ItemKind::Leaf)?;

    // 1. 段二分定位 key 应该插入的段
    let seg_idx = idx.locate_segment(key);
    let mut cur_seg_idx = seg_idx;
    dprintln!(
        leaf,
        "[LEAF_INSERT] key={:?} seg_idx={} key_count={} segments={}",
        std::str::from_utf8(key).unwrap_or("?"),
        seg_idx,
        page_key_count(page),
        idx.segments.len()
    );

    // 2. ⭐ 空间预检 + pre_split (2026-08-02 修复):
    //    先估算空间需求, 不足则直接 PageFull (页数据未修改, checkpoint 一致).
    //    充足才执行 pre_split_segment + 插入.
    let need_pre_split = idx.segments[cur_seg_idx].item_count >= MAX_PER_CHECKPOINT;
    {
        // 估算新 item 大小: key + value + 编码开销 (shared/varint/头)
        let est_item = key.len() + value.len() + 20;
        // pre_split 会多一个段 = 多一个 checkpoint entry (4B)
        let cp_growth = if need_pre_split {
            crate::checkpoint::CHECKPOINT_SIZE
        } else {
            0
        };
        let cp_size = crate::checkpoint::checkpoint_area_size(idx.segments.len()) + cp_growth;
        let free_off = page_free_off(page) as usize;
        if free_off + est_item + cp_size + PAGE_FOOTER_SIZE > page.len() {
            return Err(PageError::PageFull);
        }
    }
    // ⭐ 2026-10-16 (审计新 P0-1 同根因): 上面的 est 预检是启发式上界,
    // 仍存在 "pre_split 成功改写页 → push_back 才失败" 的窗口. 存快照兜底,
    // 恢复"失败的插入不改变页"强不变量 (pre_split_segment 内部已有精确
    // 边界自检, 放不下时不会改字节; 快照覆盖的是其之后的 push_back 失败).
    let mut snapshot: Option<Vec<u8>> = None;
    if need_pre_split {
        snapshot = Some(page.to_vec());
        pre_split_segment(page, &mut idx, cur_seg_idx, ItemKind::Leaf)?;
        cur_seg_idx = idx.locate_segment(key);
    }

    // 3. 段内顺序扫描找到 prev_ptr (指向 <key 的最后一个 item)
    dprintln!(
        leaf,
        "[LEAF_INSERT] Starting segment scan at cur_seg_idx={}, first_off={}",
        cur_seg_idx,
        idx.segments[cur_seg_idx].first_item_off
    );
    let mut ptr = LeafItemPtr::new(page, idx.segments[cur_seg_idx].first_item_off as usize)?;
    let mut prev_ptr = ptr.clone();
    loop {
        if ptr.key() >= key {
            // ptr 是第一个 >= key 的 item. prev_ptr 是 < key 的最后一个 item.
            break;
        }
        // ptr.key() < key, 推进 prev_ptr 和 ptr
        prev_ptr = ptr.clone();
        let next = ptr
            .next()
            .map_err(|e| PageError::ItemDecode(format!("next: {e}")))?;
        match next {
            None => {
                // 到段末尾, prev_ptr 是段尾 item
                break;
            }
            Some(p) => ptr = p,
        }
    }

    // 4. 检查 key 是否已存在
    //    loop 退出时 ptr 是第一个 >= key 的 item. 若 ptr.key() == key, 已存在.
    if ptr.key() == key {
        dprintln!(leaf, "[LEAF_INSERT] key already exists, returning Err");
        // **重要**: pre_split 可能已经修改了 page, 需要 write_back 保存 pre_split 的变更.
        // 否则 page 的 cp array 与 page bytes 不一致.
        idx.write_back(page)?;
        return Err(PageError::ItemDecode(
            "key exists, overwrite not yet supported".into(),
        ));
    }

    // 5. 调用 leaf_push_back (用 prev_ptr 而非 ptr, 因为 ptr 可能是新 key 的位置)
    let prev_key = prev_ptr.key().to_vec();
    let insert_off = prev_ptr.byte_offset() + prev_ptr.total_len();
    // 定位 prev_ptr 所在的段 (不是 insert_off! 边界情况下 prev_ptr 在 seg[N] 末尾,
    // insert_off == seg[N+1].first_item_off, 新 item 物理上在 seg[N] 末尾).
    let seg_idx_for_push = idx.find_segment_by_offset(prev_ptr.byte_offset());
    // ptr 借用 page, 必须先 drop 再 mut borrow
    drop(ptr);
    drop(prev_ptr);
    if let Err(e) = leaf_push_back(
        page,
        &mut idx,
        &prev_key,
        insert_off,
        key,
        value,
        seg_idx_for_push,
    ) {
        // ⭐ L2: pre_split 可能已改写页字节; 恢复快照, 失败的插入不得留下污染页
        if let Some(snap) = &snapshot {
            page.copy_from_slice(snap);
        }
        return Err(e);
    }

    // 6. 写回 PageIndex (cp array + header.key_count)
    dprintln!(
        leaf,
        "[LEAF_INSERT] before write_back: idx.segments.len={}, segments={:?}",
        idx.segments.len(),
        idx.segments
            .iter()
            .map(|s| (s.item_count, s.first_item_off))
            .collect::<Vec<_>>()
    );
    idx.write_back(page)?;

    Ok(())
}
