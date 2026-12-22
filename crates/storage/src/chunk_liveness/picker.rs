use std::collections::HashMap;

use crate::types::{CHUNKS_PER_BLOCK, PageKey, pages_per_chunk_for};

use super::state::ChunkLiveness;

impl ChunkLiveness {
    /// ⭐ victim 选择: 全扫挑 live 最小的两个 chunk (live > 0),
    /// 满足 live_a + live_b <= PAGES_PER_CHUNK 且不被 exclude 排除.
    /// 返回 (dst, src): dst = live 较大者 (死槽少, 被填充), src = 较小者 (被搬空).
    pub fn pick_compact_victims(
        &self,
        threshold: u8,
        exclude: &dyn Fn(PageKey) -> bool,
    ) -> Option<(PageKey, PageKey)> {
        // Compact only between chunks with the same runtime page size. Keep
        // the two smallest live counts per size, then choose the size with the
        // most attractive pair.
        let mut best: HashMap<u16, (usize, u16)> = HashMap::new();
        let mut second: HashMap<u16, (usize, u16)> = HashMap::new();
        for (idx, &live) in self.live.iter().enumerate() {
            if live == 0 || live >= threshold as u16 {
                continue;
            }
            let key = PageKey {
                file_id: (idx / CHUNKS_PER_BLOCK) as u32,
                chunk_idx: (idx % CHUNKS_PER_BLOCK) as u8,
            };
            if exclude(key) {
                continue;
            }
            let Some(&page_size) = self.chunk_page_sizes.get(&idx) else {
                continue;
            };
            match best.get(&page_size).copied() {
                None => {
                    best.insert(page_size, (idx, live));
                }
                Some((_, best_live)) if live < best_live => {
                    second.insert(page_size, best.insert(page_size, (idx, live)).unwrap());
                }
                _ => match second.get(&page_size).copied() {
                    None => {
                        second.insert(page_size, (idx, live));
                    }
                    Some((_, second_live)) if live < second_live => {
                        second.insert(page_size, (idx, live));
                    }
                    _ => {}
                },
            }
        }
        let key_of = |idx: usize| PageKey {
            file_id: (idx / CHUNKS_PER_BLOCK) as u32,
            chunk_idx: (idx % CHUNKS_PER_BLOCK) as u8,
        };
        let mut chosen: Option<(u16, usize, u16, usize, u16)> = None;
        for (&page_size, &(a_idx, a_live)) in &best {
            let Some(&(b_idx, b_live)) = second.get(&page_size) else {
                continue;
            };
            let capacity = pages_per_chunk_for(page_size as usize) as u16;
            if a_live + b_live > capacity {
                continue;
            }
            if chosen.is_none_or(|(_, _, al, _, bl)| a_live + b_live < al + bl) {
                chosen = Some((page_size, a_idx, a_live, b_idx, b_live));
            }
        }
        let (_, a_idx, _, b_idx, _) = chosen?;
        // dst = live 较大者, src = live 较小者: 搬运字节最少.
        Some((key_of(b_idx), key_of(a_idx)))
    }

    /// ⭐ B-drain: 全扫 block_active 选活跃 chunk 数最小的非空 block
    /// (“最小堆”语义, 惰性全扫实现 — 平坦 u16 数组扫描微秒级,
    /// 仅在 chunk compact 完成时调用, 零堆维护成本).
    /// 条件: 0 < active <= threshold (全空 block 走既有 unlink 路径).
    pub fn pick_block_drain_candidate(
        &self,
        threshold: u16,
        exclude_file: &dyn Fn(u32) -> bool,
    ) -> Option<u32> {
        let mut best: Option<(u32, u16)> = None;
        for (f, &active) in self.block_active.iter().enumerate() {
            if active == 0 || active > threshold || exclude_file(f as u32) {
                continue;
            }
            match best {
                None => best = Some((f as u32, active)),
                Some((_, ba)) if active < ba => best = Some((f as u32, active)),
                _ => {}
            }
        }
        best.map(|(f, _)| f)
    }

    /// ⭐ B-drain: 目标 block 内选一个活 chunk 作 src (live 最小优先,
    /// 搬运字节最少). 无可选 (全被排除/全死) → None.
    pub fn pick_src_in_block(
        &self,
        file_id: u32,
        exclude: &dyn Fn(PageKey) -> bool,
    ) -> Option<PageKey> {
        let start = file_id as usize * CHUNKS_PER_BLOCK;
        let end = (start + CHUNKS_PER_BLOCK).min(self.live.len());
        let mut best: Option<(PageKey, u16)> = None;
        for (idx, &l) in self.live.iter().enumerate().take(end).skip(start) {
            if l == 0 {
                continue;
            }
            let key = PageKey {
                file_id,
                chunk_idx: (idx - start) as u8,
            };
            if exclude(key) {
                continue;
            }
            match best {
                None => best = Some((key, l)),
                Some((_, bl)) if l < bl => best = Some((key, l)),
                _ => {}
            }
        }
        best.map(|(k, _)| k)
    }

    /// ⭐ B-drain: 选能容纳 need 个活页的 dst chunk (死槽充足且自身有活页,
    /// live 最小优先 — 同时推进 dst 自身的密实度). 无宿主 → None
    /// (caller 兑底开 bump 新 chunk).
    pub fn pick_dst_for_page_size(
        &self,
        page_size: usize,
        need: usize,
        exclude: &dyn Fn(PageKey) -> bool,
    ) -> Option<PageKey> {
        let mut best: Option<(PageKey, u16)> = None;
        let capacity = pages_per_chunk_for(page_size);
        for (idx, &live) in self.live.iter().enumerate() {
            if live == 0
                || live as usize + need > capacity
                || self.chunk_page_sizes.get(&idx) != Some(&(page_size as u16))
            {
                continue;
            }
            let key = PageKey {
                file_id: (idx / CHUNKS_PER_BLOCK) as u32,
                chunk_idx: (idx % CHUNKS_PER_BLOCK) as u8,
            };
            if exclude(key) {
                continue;
            }
            match best {
                None => best = Some((key, live)),
                Some((_, best_live)) if live < best_live => best = Some((key, live)),
                _ => {}
            }
        }
        best.map(|(key, _)| key)
    }
}
