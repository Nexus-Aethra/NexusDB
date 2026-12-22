use crate::checkpoint::{CHECKPOINT_HEADER_SIZE, CHECKPOINT_SIZE};
use crate::dprintln;
use crate::error::PageError;
use crate::header::{PAGE_HEADER_SIZE, page_free_off, page_key_count};
use crate::item::{ItemKind, decode_item};

use super::types::{PageIndex, Segment};

impl PageIndex {
    /// 从 page 字节加载 PageIndex.
    ///
    /// 假设 page 已经包含哨兵 (key_count >= 1).
    /// cp[0] 段包含哨兵 + 真实 items.
    #[allow(clippy::needless_borrow)] // 显式 `&Vec<u8>` 在 String::from_utf8_lossy 调用更清晰
    pub fn load(page: &[u8], kind: ItemKind) -> Result<Self, PageError> {
        let key_count = page_key_count(page) as usize;
        let (hdr, _) = crate::checkpoint::read_checkpoint_header(page);
        let cp_count = hdr.checkpoint_count as usize;
        // ⭐ 2026-10-17 (审计 P2): cp_count 来自磁盘, 不可信. 旧实现直接
        // `for i in 0..cp_count` 读 cp: 损坏页 (cp_count >= 4093) 会使
        // `hdr_off-(i+1)*4` usize 下溢, debug/release 均 panic. 先校验
        // 容量上界: 整个 cp 数组必须能放进 [PAGE_HEADER_SIZE,
        // CHECKPOINT_AREA_END) 区间.
        let cp_capacity = (page
            .len()
            .saturating_sub(PAGE_HEADER_SIZE + CHECKPOINT_HEADER_SIZE))
            / CHECKPOINT_SIZE;
        if cp_count > cp_capacity {
            return Err(PageError::InvalidHeader);
        }
        dprintln!(
            index,
            "[PAGE_INDEX_LOAD] BEGIN key_count={} cp_count={} free_off={}",
            key_count,
            cp_count,
            page_free_off(page)
        );

        let mut segments = Vec::with_capacity(cp_count);

        for i in 0..cp_count {
            let cp = crate::checkpoint::read_checkpoint(page, i);
            // decode 段首 item (必然 shared=0)
            dprintln!(
                index,
                "[PAGE_INDEX_LOAD] decoding cp[{}] at off={} (free_off={})",
                i,
                cp.first_item_off,
                page_free_off(page)
            );
            let (item, _) = match decode_item(page, cp.first_item_off as usize, kind) {
                Ok(v) => v,
                Err(e) => {
                    dprintln!(
                        index,
                        "[PAGE_INDEX_LOAD] cp[{}] decode FAILED at off={} free_off={}: {}",
                        i,
                        cp.first_item_off,
                        page_free_off(page),
                        e
                    );
                    return Err(e);
                }
            };
            dprintln!(
                index,
                "[PAGE_INDEX_LOAD] cp[{}] first_item_off={} item_count={} shared={} key_unshared_len={} key={:?}",
                i,
                cp.first_item_off,
                cp.item_count,
                item.shared_prefix_len,
                item.key_unshared_len,
                String::from_utf8_lossy(&item.key_unshared)
            );
            if item.shared_prefix_len != 0 {
                // 出错时 dump 段首 item 周围 32B 原始字节, 帮助定位 cp[] 指向非 item 边界的情况
                let raw_off = cp.first_item_off as usize;
                let raw_end = (raw_off + 32).min(page.len());
                dprintln!(
                    index,
                    "[PAGE_INDEX_LOAD] cp[{}] BAD shared={} at off={}, raw bytes[{}..{}]: {:02X?}",
                    i,
                    item.shared_prefix_len,
                    raw_off,
                    raw_off,
                    raw_end,
                    &page[raw_off..raw_end]
                );
                return Err(PageError::ItemDecode(format!(
                    "cp[{}] segment head item must have shared=0, got shared={} at off={} (key={:?})",
                    i,
                    item.shared_prefix_len,
                    cp.first_item_off,
                    String::from_utf8_lossy(&item.key_unshared)
                )));
            }
            // 调试: 遍历该段内所有 item, 验证 keys
            // ⭐ 审计 P2 (2026-10-17): 这段是**纯诊断**代码, 但 decode/full_key
            // 带 Err 语义 (不可被 DCE), release 也全额执行 — 实测 ~1.29µs/次,
            // 而 load 是每次读页的热路径. 收敛到 debug_assertions: debug/测试
            // 保留完整校验, release 零成本 (页级正确性由读取路径的 decode 兼底).
            if cfg!(debug_assertions) && i < 4 {
                let mut off = cp.first_item_off as usize;
                let mut prev_key: Vec<u8> = Vec::new();
                for j in 0..cp.item_count {
                    let (it, n) = match decode_item(page, off, kind) {
                        Ok(v) => v,
                        Err(e) => {
                            dprintln!(
                                index,
                                "[PAGE_INDEX_LOAD] cp[{}].item[{}] decode FAILED at off={}: {}",
                                i,
                                j,
                                off,
                                e
                            );
                            return Err(e);
                        }
                    };
                    let full = it.full_key(&prev_key)?;
                    dprintln!(
                        index,
                        "[PAGE_INDEX_LOAD]   cp[{}].item[{}] off={} key={:?} value={:?}",
                        i,
                        j,
                        off,
                        String::from_utf8_lossy(&full),
                        std::str::from_utf8(it.value).unwrap_or("?")
                    );
                    prev_key = full;
                    off += n;
                }
            }

            segments.push(Segment {
                first_item_off: cp.first_item_off,
                item_count: cp.item_count,
                first_full_key: item.key_unshared.to_vec(),
            });
        }

        Ok(Self {
            segments,
            key_count,
        })
    }
    /// Locate the checkpoint segment for `key` directly in the page bytes.
    ///
    /// This is the read-hot-path counterpart of [`Self::load`] +
    /// [`Self::locate_segment`]: it decodes only O(log segments) segment-head
    /// items and allocates no `Segment`/key vectors.
    pub fn locate_segment_in_place(
        page: &[u8],
        kind: ItemKind,
        key: &[u8],
    ) -> Option<(usize, crate::checkpoint::Checkpoint)> {
        let (hdr, _) = crate::checkpoint::read_checkpoint_header(page);
        let cp_count = hdr.checkpoint_count as usize;
        let cp_capacity = page
            .len()
            .saturating_sub(PAGE_HEADER_SIZE + CHECKPOINT_HEADER_SIZE)
            / CHECKPOINT_SIZE;
        if cp_count == 0 || cp_count > cp_capacity {
            return None;
        }
        let mut lo = 0usize;
        let mut hi = cp_count;
        let mut best: Option<(usize, crate::checkpoint::Checkpoint)> = None;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let cp = crate::checkpoint::read_checkpoint(page, mid);
            let (item, _) = decode_item(page, cp.first_item_off as usize, kind).ok()?;
            if item.shared_prefix_len != 0 {
                return None;
            }
            if item.key_unshared <= key {
                best = Some((mid, cp));
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        best.or_else(|| Some((0, crate::checkpoint::read_checkpoint(page, 0))))
    }
}
