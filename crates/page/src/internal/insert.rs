// Internal page 子模块：insert。
use super::*;
use crate::checkpoint::Checkpoint;
use crate::checkpoint::CheckpointHeader;
use crate::checkpoint::write_checkpoint;
use crate::checkpoint::write_checkpoint_header;
use crate::error::PageError;
use crate::header::PAGE_HEADER_SIZE;
use crate::header::PageType;
use crate::header::page_key_count;
use crate::header::page_set_free_off;
use crate::header::page_type;
use crate::index::PageIndex;
use crate::item::ItemKind;
use crate::item::encode_internal_item;
use crate::ptr::InternalItemPtr;

/// 在 internal page 中插入 (separator_key, child_vpid).
/// 使用 PageIndex + push_back (与 leaf_insert 流程一致).
pub fn internal_insert(page: &mut [u8], sep_key: &[u8], child_vpid: u64) -> Result<(), PageError> {
    internal_insert_impl(page, sep_key, child_vpid, false)
}

/// WAL 重放专用: separator 已存在时更新 child, 使部分刷盘状态下的分裂传播幂等。
pub fn internal_insert_or_update(
    page: &mut [u8],
    sep_key: &[u8],
    child_vpid: u64,
) -> Result<(), PageError> {
    internal_insert_impl(page, sep_key, child_vpid, true)
}

fn internal_insert_impl(
    page: &mut [u8],
    sep_key: &[u8],
    child_vpid: u64,
    upsert: bool,
) -> Result<(), PageError> {
    use crate::checkpoint::MAX_PER_CHECKPOINT;
    use crate::index::{apply_pre_split, plan_pre_split, pre_split_fits};

    if page_type(page) != PageType::Internal {
        return Err(PageError::InvalidPageType {
            expected: PageType::Internal,
            got: page_type(page),
        });
    }
    if sep_key.is_empty() {
        return Err(PageError::ItemDecode(
            "empty key is reserved for sentinel".into(),
        ));
    }
    if page_key_count(page) == 0 {
        // 0 真实 keys: 调用 init_sentinel 风格的初始化, 但用 internal encoding.
        let mut buf = [0u8; 4096];
        let n = encode_internal_item(&mut buf, &[], &[], 0)?;
        let off = PAGE_HEADER_SIZE;
        page[off..off + n].copy_from_slice(&buf[..n]);
        page_set_free_off(page, (off + n) as u16);
        let hdr = CheckpointHeader {
            checkpoint_count: 1,
            ..Default::default()
        };
        write_checkpoint_header(page, hdr);
        write_checkpoint(
            page,
            0,
            Checkpoint {
                item_count: 1,
                first_item_off: off as u16,
            },
        );
    }

    let mut idx = PageIndex::load(page, ItemKind::Internal)?;

    // 1. 段二分定位
    let seg_idx = idx.locate_segment(sep_key);
    let mut cur_seg_idx = seg_idx;

    // 2. ⭐ 空间预检 + pre_split (2026-10-16 修复, 审计新 P0-1):
    //
    //    旧实现无任何预检直接执行 pre_split: 近满页上 mid item 的 full-key
    //    重编码 (长共享前缀 key 可膨胀数百字节) 使 copy_within 越界 panic,
    //    或使 free_off 写穿 checkpoint 区; 且随后 push_back 的 PageFull
    //    错误路径上 write_back 不执行 — 调用方 (btree split 路径) 会把
    //    污染页拆分后持久化 → 静默丢数据. 与 2026-08-02 leaf 冷启动事故
    //    (docs/bug-cold-start-data-loss.md) 同根因, 当年只修了 leaf 侧.
    //
    //    修法 (对齐 leaf.rs 的 2026-08-02 模式, 但用精确值而非估算):
    //    a. 只读演算 plan, 精确边界检查 — 放不下则 PageFull, 页数据未修改;
    //    b. 快照兜底 — 万一 pre_split 之后 push_back 才失败, 恢复
    //       "失败的插入不改变页"强不变量.
    let mut snapshot: Option<Vec<u8>> = None;
    if idx.segments[cur_seg_idx].item_count >= MAX_PER_CHECKPOINT {
        let plan = plan_pre_split(page, &idx, cur_seg_idx, ItemKind::Internal)?;
        if !pre_split_fits(page, &idx, &plan) {
            return Err(PageError::PageFull); // 页数据未修改, checkpoint 一致
        }
        snapshot = Some(page.to_vec());
        apply_pre_split(page, &mut idx, cur_seg_idx, &plan)?;
        cur_seg_idx = idx.locate_segment(sep_key);
    }

    // 3. 段内顺序扫描找 prev_ptr (与 leaf_insert 同样的设计)
    //    prev_ptr = 段内 <sep_key 的最后一个 item (插入位置在 prev_ptr 之后)
    //    哨兵也作为 prev_ptr 候选 (空 key 是所有真实 key 的 prev)
    let mut ptr = InternalItemPtr::new(page, idx.segments[cur_seg_idx].first_item_off as usize)?;
    let mut prev_ptr = ptr.clone();
    loop {
        if ptr.key() >= sep_key {
            break;
        }
        prev_ptr = ptr.clone();
        let next = ptr
            .next()
            .map_err(|e| PageError::ItemDecode(format!("next: {e}")))?;
        match next {
            None => break,
            Some(p) => ptr = p,
        }
    }

    // 4. 检查重复 (sep_key 已存在). Crash replay can start from a
    // partially flushed tree where the parent already contains this
    // separator but still points at the pre-split child. Treat separator
    // insertion as an upsert so the newly split right page becomes reachable.
    if ptr.key() == sep_key {
        let existing_child = ptr.child_vpid();
        drop(ptr);
        drop(prev_ptr);
        idx.write_back(page)?;
        if !upsert {
            return Err(PageError::ItemDecode(
                "key exists, overwrite not yet supported".into(),
            ));
        }
        if existing_child != child_vpid && !internal_update(page, sep_key, child_vpid)? {
            return Err(PageError::ItemDecode(
                "internal separator exists but child update failed".into(),
            ));
        }
        return Ok(());
    }
    if let Some(p) = ptr
        .next()
        .map_err(|e| PageError::ItemDecode(format!("next: {e}")))?
        && p.key() == sep_key
    {
        let existing_child = p.child_vpid();
        drop(p);
        drop(ptr);
        drop(prev_ptr);
        idx.write_back(page)?;
        if !upsert {
            return Err(PageError::ItemDecode(
                "key exists, overwrite not yet supported".into(),
            ));
        }
        if existing_child != child_vpid && !internal_update(page, sep_key, child_vpid)? {
            return Err(PageError::ItemDecode(
                "internal separator exists but child update failed".into(),
            ));
        }
        return Ok(());
    }

    // 5. push_back (用 prev_ptr 而非 ptr, 因为 ptr 可能是新 key 的位置)
    let prev_key = prev_ptr.key().to_vec();
    let insert_off = prev_ptr.byte_offset() + prev_ptr.total_len();
    // 定位 prev_ptr 所在的段 (不是 insert_off! 边界情况下 prev_ptr 在 seg[N] 末尾,
    // insert_off == seg[N+1].first_item_off, 新 item 物理上扩展 seg[N]).
    //
    // **重要**: 必须用 prev_ptr.byte_offset() 而不是 insert_off 调用 find_segment_by_offset,
    // 因为 insert_off 恰好等于 cp[N+1].first_item_off 时, 用 insert_off 会让 find 返回 N+1
    // (因 find 使用 <=), 错误地把新 item 算到 seg[N+1] 里, 导致 cp[N+1] 指向 shared!=0 的 item.
    let seg_idx_for_push = idx.find_segment_by_offset(prev_ptr.byte_offset());
    drop(ptr);
    drop(prev_ptr);
    if let Err(e) = internal_push_back(
        page,
        &mut idx,
        &prev_key,
        insert_off,
        sep_key,
        child_vpid,
        seg_idx_for_push,
    ) {
        // ⭐ L2: pre_split 可能已改写页字节 (item 移位 + free_off 前进),
        // 而 write_back 尚未执行 — 直接返回会把"污染页"交给调用方.
        // 恢复快照, 保证失败的插入不改变页字节 (checkpoint 数组保持一致).
        if let Some(snap) = &snapshot {
            page.copy_from_slice(snap);
        }
        return Err(e);
    }
    idx.write_back(page)?;
    Ok(())
}
