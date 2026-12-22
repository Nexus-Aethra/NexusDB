// Internal page 子模块：split。
use crate::checkpoint::Checkpoint;
use crate::checkpoint::CheckpointHeader;
use crate::checkpoint::write_checkpoint;
use crate::checkpoint::write_checkpoint_header;
use crate::error::PageError;
use crate::header::PAGE_HEADER_SIZE;
use crate::header::PageType;
use crate::header::page_free_off;
use crate::header::page_init_header;
use crate::header::page_key_count;
use crate::header::page_set_free_off;
use crate::header::page_set_key_count;
use crate::header::page_set_vpid;
use crate::header::page_type;
use crate::header::page_vpid;
use crate::index::PageIndex;
use crate::item::ItemKind;
use crate::item::decode_item;
use crate::item::encode_internal_item;

/// 分裂 internal page.
///
/// 流程与 `leaf_split` 一致, 但保留 first_child_left / first_child_right.
/// mid 真实 key 的 child_vpid 移到 right (作为 right 的 first_child).
pub fn internal_split(left: &mut [u8], right: &mut [u8]) -> Result<Vec<u8>, PageError> {
    use crate::dprintln;
    if page_type(left) != PageType::Internal {
        return Err(PageError::InvalidPageType {
            expected: PageType::Internal,
            got: page_type(left),
        });
    }
    let real_keys = page_key_count(left) as usize;
    if real_keys < 2 {
        return Err(PageError::SplitTooFew(real_keys));
    }
    let mid = real_keys / 2;
    dprintln!(
        internal,
        "[INTERNAL_SPLIT] BEGIN real_keys={} mid={} first_child_left={} free_off={}",
        real_keys,
        mid,
        page_vpid(left),
        page_free_off(left)
    );

    // Step 1: 顺序扫描找 split point (mid_off = left last item 末 = k_0009 末)
    let first_child_left = page_vpid(left);
    let mut off = PAGE_HEADER_SIZE;
    let mut prev_key: Vec<u8> = Vec::new();
    let mut mid_off: usize = 0;
    let mut mid_full_key: Vec<u8> = Vec::new();
    let mut mid_child_vpid: u64 = 0;
    let mut mid_n: usize = 0;
    // **重要**: 检测源 page 是否有 sentinel (i=0 item is sentinel iff shared=0, key="", child=0).
    // 如果有 sentinel, loop 用 i==mid 取左半最后, i==mid+1 取右半第一.
    // 如果没有 (例如 right page from previous split), loop 用 i==mid 取右半第一, i==mid-1 取左半最后.
    let (first_item, _first_n) = decode_item(left, PAGE_HEADER_SIZE, ItemKind::Internal)?;
    let has_sentinel = first_item.shared_prefix_len == 0
        && first_item.key_unshared_len == 0
        && first_item.child_vpid == 0;
    if has_sentinel {
        // Loop: i=0=sentinel, i=1..=mid=mid 真实 keys, i=mid+1=mid+1-th 真实 key (right 第一)
        for i in 0..(mid + 2) {
            let (item, n) = decode_item(left, off, ItemKind::Internal)?;
            let full = item.full_key(&prev_key)?;
            dprintln!(
                internal,
                "[INTERNAL_SPLIT] i={} off={} n={} key={:?} child={}",
                i,
                off,
                n,
                String::from_utf8_lossy(&full),
                item.child_vpid
            );
            if i == mid {
                // left 最后 (i=mid-th 0-indexed = k_{mid-1}): split point
                mid_off = off + n;
            }
            if i == mid + 1 {
                // right 第一 (i=mid+1-th = k_{mid})
                mid_full_key = full;
                mid_child_vpid = item.child_vpid;
                mid_n = n;
                break;
            }
            prev_key = full;
            off += n;
        }
    } else {
        // 无 sentinel: i=0 = 第一个真实 key (k_0), i=mid-1 = 左半最后, i=mid = 右半第一
        // 循环跑到 i=mid+1, 这样能取到 i=mid 的 mid_n.
        for i in 0..(mid + 2) {
            let (item, n) = decode_item(left, off, ItemKind::Internal)?;
            let full = item.full_key(&prev_key)?;
            dprintln!(
                internal,
                "[INTERNAL_SPLIT] [no-sentinel] i={} off={} n={} key={:?} child={}",
                i,
                off,
                n,
                String::from_utf8_lossy(&full),
                item.child_vpid
            );
            if i == mid - 1 && mid > 0 {
                // 左半最后 (i=mid-1-th)
                mid_off = off + n;
            }
            if i == mid {
                // 右半第一 (i=mid-th)
                mid_full_key = full;
                mid_child_vpid = item.child_vpid;
                mid_n = n;
                break;
            }
            prev_key = full;
            off += n;
        }
    }
    let mut new_prev_key = mid_full_key.clone();
    let left_orig_free = page_free_off(left) as usize;

    // Step 2: 初始化 right
    page_init_header(right, PageType::Internal);
    // 必须设置 checkpoint_count=1, 否则 PageIndex::load 会读成 0 segments.
    write_checkpoint_header(
        right,
        CheckpointHeader {
            checkpoint_count: 1,
            ..Default::default()
        },
    );
    // 显式设置 cp[0] 指向 mid item
    write_checkpoint(
        right,
        0,
        Checkpoint {
            item_count: 1, // 临时
            first_item_off: PAGE_HEADER_SIZE as u16,
        },
    );
    // right 的 first_child = mid_child_vpid (mid 真实 key 的 child)
    crate::header::page_set_vpid(right, mid_child_vpid);

    // Step 3: 写 right
    //     第一个: mid item (shared=0, full key, child=mid_child_vpid)
    //     后续: 从 left[mid_off + mid_n .. orig_free] 重新 prefix-compress
    let mut write_off = PAGE_HEADER_SIZE;
    let mut new_key_count: u16 = 0;

    {
        let mut buf = [0u8; 4096];
        let n = encode_internal_item(&mut buf, &[], &mid_full_key, mid_child_vpid)?;
        right[write_off..write_off + n].copy_from_slice(&buf[..n]);
        write_off += n;
        new_key_count += 1;
    }

    let mut cur = mid_off + mid_n;
    while cur < left_orig_free {
        let (item, n) = decode_item(left, cur, ItemKind::Internal)?;
        let full = item.full_key(&new_prev_key)?;
        let mut buf = [0u8; 4096];
        let enc_n = encode_internal_item(&mut buf, &new_prev_key, &full, item.child_vpid)?;
        right[write_off..write_off + enc_n].copy_from_slice(&buf[..enc_n]);
        write_off += enc_n;
        new_prev_key = full;
        new_key_count += 1;
        cur += n;
    }

    // Step 4: 截断 left — 清零 mid_off..orig_free 字节, 更新 free_off + key_count
    left[mid_off..left_orig_free].fill(0);
    page_set_free_off(left, mid_off as u16);
    page_set_key_count(left, mid as u16);
    page_set_vpid(left, first_child_left);

    // Step 5: 写回 PageIndex
    // 重要: 先把 left 的 cp header 重置为 0, 避免 PageIndex::load 读到旧的 cp_count 引用已清零区域.
    write_checkpoint_header(left, CheckpointHeader::default());
    let left_kc = page_key_count(left);
    let left_idx = PageIndex::load(left, ItemKind::Internal)?;
    if left_idx.segments.is_empty() && left_kc > 0 {
        // 防御性: 与 leaf_split 一致, load 返回 0 segments 时手动建 cp[0].
        //
        // ⚠️ 2026-10-16 修复 (新 P0-1 下游): item_count 必须按**本页有无哨兵**计算:
        //   - 有哨兵页 (root 等): items = 哨兵 + left_kc 个真实 key → left_kc + 1
        //   - 无哨兵页 (上一次 split 产生的 right 页再分裂时的左半):
        //     items = left_kc 个真实 key → left_kc
        // 旧实现硬编码 +1, 对无哨兵页多数一个**幽灵 item** — 段表声称的 item 数
        // 超过实际数据, 后续 insert 的段内 walk 会越过 free_off 踩到零区/垃圾,
        // 表现为 push_back copy_within 的 "slice index starts at X but ends at Y"
        // panic 或静默错路由. (leaf_split 无此问题: leaf 页必有哨兵.)
        let left_item_count = if has_sentinel { left_kc + 1 } else { left_kc };
        write_checkpoint(
            left,
            0,
            Checkpoint {
                item_count: left_item_count,
                first_item_off: PAGE_HEADER_SIZE as u16,
            },
        );
        write_checkpoint_header(
            left,
            CheckpointHeader {
                checkpoint_count: 1,
                ..Default::default()
            },
        );
    } else {
        left_idx.write_back(left)?;
    }

    // 修正 right 的 cp[0].item_count = 实际 item 数 (覆盖临时值 1)
    write_checkpoint(
        right,
        0,
        Checkpoint {
            item_count: new_key_count,
            first_item_off: PAGE_HEADER_SIZE as u16,
        },
    );
    page_set_free_off(right, write_off as u16);
    page_set_key_count(right, new_key_count);
    let right_idx = PageIndex::load(right, ItemKind::Internal)?;
    right_idx.write_back(right)?;

    Ok(mid_full_key)
}
