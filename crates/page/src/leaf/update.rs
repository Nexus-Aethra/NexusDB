// Leaf page 子模块：update。
use crate::dprintln;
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
use crate::item::encode_leaf_item;
use crate::ptr::LeafItemPtr;
use crate::varint::decode_varint;

/// 更新 leaf page 中 key 对应的 value. 返回 Ok(true) 表示成功, Ok(false) 表示 key 不存在.
///
/// 与 insert 的区别: 不允许新增 key, 也不允许哨兵占用.
///
/// # 流程
/// 1. 找 ptr 指向 key (locate_segment + 段内 next)
/// 2. 计算 prev_key (= ptr 之前 item 的 full key)
/// 3. 解码旧 item, 计算 old_n 和 value 字节偏移
/// 4. 计算 new_n = encode_leaf_item(prev_key, key, new_value)
/// 5. 若 new_n == old_n: 就地替换 value (含 vint 前缀). 不动 PageIndex.
///    否则: 大块后移 (old_n != new_n), 重写 item 字节, 更新 free_off + PageIndex.
///
/// # 设计要点
/// - `prev_key` 不变 → shared_prefix_len 和 key_unshared 字节都不变
/// - 只替换 vint(value_len) + value bytes
/// - new_n != old_n 时, 后续 items 物理后移/前移, free_off 调整
///
/// Update an existing key and return metadata derived from its old value.
///
/// This is the overwrite-write hot-path counterpart to [`leaf_get_with`]: it
/// parses the page and finds the item once, exposes the old value to `f`, then
/// updates that same located item.  `Ok(None)` means the key was absent.
pub fn leaf_update_with<R>(
    page: &mut [u8],
    key: &[u8],
    new_value: &[u8],
    f: impl FnOnce(&[u8]) -> R,
) -> Result<Option<R>, PageError> {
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
        return Ok(None);
    }

    let mut idx = PageIndex::load(page, ItemKind::Leaf)?;
    let seg_idx = idx.locate_segment(key);
    let seg_first_off = idx.segments[seg_idx].first_item_off;
    let mut ptr = LeafItemPtr::new(page, seg_first_off as usize)?;
    // 哨兵跳过: 拿真实 prev_key 用 (否则 prev_ptr.key() 是 "", 而非哨兵的 prev — 但哨兵是 item 0,
    // 它的 prev 是空. 跳过哨兵后, prev_ptr 应指向哨兵自身, key="").
    let mut prev_ptr: Option<LeafItemPtr> = None;
    if seg_idx == 0 && ptr.key().is_empty() {
        // 哨兵本身就是 first 段首, prev 是空. 记录哨兵为 prev_ptr.
        prev_ptr = Some(ptr.clone());
        ptr = match ptr
            .next()
            .map_err(|e| PageError::ItemDecode(format!("next: {e}")))?
        {
            Some(p) => p,
            None => return Ok(None),
        };
    }

    // 顺序扫描找 target item, 同步跟踪 prev_ptr (用于 prev_key).
    // **关键**: 循环进入时 prev_ptr 还没记录 ptr, 必须先把 ptr 作为 prev 记下,
    // 再 `next()` 推进 ptr. 退出时 prev_ptr.key() 是 target 之前那个 item 的 full key.
    if prev_ptr.is_none() {
        prev_ptr = Some(ptr.clone());
    }
    loop {
        if ptr.key() == key {
            break;
        }
        prev_ptr = Some(ptr.clone());
        let cur = match ptr
            .next()
            .map_err(|e| PageError::ItemDecode(format!("next: {e}")))?
        {
            Some(p) => p,
            None => return Ok(None),
        };
        ptr = cur;
    }
    let prev_ptr = prev_ptr.expect("loop must set prev_ptr");

    let old_off = ptr.byte_offset();
    let old_n = ptr.total_len();
    // ⭐ 修复 (2026-07-26): target 恰好是段首 item 时 (seg_idx > 0, 扫描第一个就命中),
    // prev_ptr 初始化为 target 自身 → prev_key == key → 重编码后 shared = len-1,
    // 破坏段首 shared=0 自包含不变量 (memtier 长公共前缀 key 覆盖写必现:
    // "segment head item must have shared=0, got shared=15").
    // 段首的编码语义 prev 必须视为空 (shared=0), 与原 encoding 一致.
    let prev_key = if prev_ptr.byte_offset() == old_off {
        Vec::new()
    } else {
        prev_ptr.key().to_vec()
    };

    // 解码旧 item, 取 value 起始偏移
    let (old_item, _) = decode_item(page, old_off, ItemKind::Leaf)?;
    let key_end = old_off + 4 + old_item.key_unshared_len as usize;
    // 跳过 vint(value_len) 拿到 value 起始
    let (v_len, vint_size) = decode_varint(&page[key_end..])
        .ok_or_else(|| PageError::ItemDecode("bad varint for value_len".into()))?;
    let value_off = key_end + vint_size;
    let value_end = value_off + v_len as usize;
    if value_end > old_off + old_n {
        return Err(PageError::ItemDecode("value exceeds leaf item".into()));
    }
    let old_value = f(&page[value_off..value_end]);

    // 计算 new_n (基于 prev_key)
    let mut new_buf = [0u8; 4096];
    let new_n = encode_leaf_item(&mut new_buf, &prev_key, key, new_value)?;

    let free_off_before = page_free_off(page) as usize;

    if new_n == old_n {
        // 快路径: 同字节数, 就地覆盖 [old_off .. old_off + old_n]
        dprintln!(
            leaf,
            "[LEAF_UPDATE] in-place at off={} (same size {})",
            old_off,
            old_n
        );
        page[old_off..old_off + new_n].copy_from_slice(&new_buf[..new_n]);
        // PageIndex 不变 (cp array 和 key_count 都无需更新)
    } else {
        // 慢路径: new_n != old_n, 需要 shift 后续 items
        let delta = new_n as isize - old_n as isize;
        // ⭐ 2026-10-16 (审计新 P0-2): 移位前空间检查.
        // 旧实现无检查: 近满页上 new_n > old_n 时 copy_within 目的端越过
        // checkpoint 区 (静默覆盖, 页损坏) 或越过 PAGE_SIZE (panic
        // "dest is out of bounds") — 合法输入 (KvLimits 内) 打崩服务,
        // release 探针实证. 空间不足返回 PageFull, 与 btree_update 既定
        // 契约一致 (其文档明示 caller 应改走 delete + insert).
        let cp_size = crate::checkpoint::checkpoint_area_size(idx.segments.len());
        let new_free = free_off_before as isize + delta;
        if new_free < 0 || new_free as usize + cp_size + PAGE_FOOTER_SIZE > page.len() {
            return Err(PageError::PageFull);
        }
        dprintln!(
            leaf,
            "[LEAF_UPDATE] shift at off={} old_n={} new_n={} delta={}",
            old_off,
            old_n,
            new_n,
            delta
        );
        // copy_within 自动处理 dst > src 或 dst < src 两种方向
        page.copy_within(old_off + old_n..free_off_before, old_off + new_n);
        page_set_free_off(page, (free_off_before as isize + delta) as u16);
        // 写新 item
        page[old_off..old_off + new_n].copy_from_slice(&new_buf[..new_n]);
        // k+1 的 prev_key 不变 (== prev_key 仍是 ptr 之前那个 item 的 full key),
        // shared 不变, 不需要重写 k+1 字节 (它的 prev_key 字节布局没变).
        // 但 k+1 在物理位置上平移了 delta 字节 (copy_within 已经处理).
        //
        // PageIndex: 后续段的 first_item_off 需要 += delta.
        let target_seg_idx = idx.find_segment_by_offset(old_off);
        for seg in idx.segments.iter_mut().skip(target_seg_idx + 1) {
            let new_off = (seg.first_item_off as isize + delta) as u16;
            seg.first_item_off = new_off;
        }
        idx.write_back(page)?;
    }

    Ok(Some(old_value))
}

/// 更新 leaf page 中 key 对应的 value. 返回 Ok(true) 表示成功, Ok(false) 表示 key 不存在.
///
/// 不需要旧值的调用者使用这个兼容包装；需要旧值元数据的覆盖写应调用
/// [`leaf_update_with`]，避免额外的 `leaf_get_with` 全页扫描。
pub fn leaf_update(page: &mut [u8], key: &[u8], new_value: &[u8]) -> Result<bool, PageError> {
    Ok(leaf_update_with(page, key, new_value, |_| ())?.is_some())
}
