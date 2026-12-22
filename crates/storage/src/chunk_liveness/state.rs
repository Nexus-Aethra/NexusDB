use std::collections::{HashMap, HashSet};

use crate::meta_cache::MetaCache;
use crate::types::{
    CHUNKS_PER_BLOCK, PID_ALIVE, PageKey, PidLocation, pages_per_chunk_for, pid_page_size,
};

/// chunk 全局索引 = file_id * CHUNKS_PER_BLOCK + chunk_idx.
pub(super) fn chunk_index(file_id: u32, chunk_idx: u8) -> usize {
    file_id as usize * CHUNKS_PER_BLOCK + chunk_idx as usize
}

/// chunk/block 活性统计 + free list (纯内存, 重启从 meta 反推).
#[derive(Debug, Default)]
pub struct ChunkLiveness {
    /// 索引 = file_id * CHUNKS_PER_BLOCK + chunk_idx, 值 = 活页数. 懒扩容.
    pub(super) live: Vec<u16>,
    /// 按 file_id 聚合: 活跃 (live > 0) chunk 数.
    pub(super) block_active: Vec<u16>,
    /// 活跃 chunk 总数 (live > 0), O(1) 查询 (GC 债务判据).
    pub(super) live_chunk_count: usize,
    /// per-chunk vpid 槽索引: 槽 → vpid (EMPTY_VPID = 空).
    /// 只对"有活页的 chunk"建表 (live 归零即移除), 避免稀疏 file_id 下
    /// 512B/chunk 的稠密数组膨胀. 供 compact 判活布局点查, 不再全扫 meta.
    pub(super) vpid_slots: HashMap<usize, Vec<u64>>,
    /// Runtime page size for each chunk that currently has live pages.
    pub(super) chunk_page_sizes: HashMap<usize, u16>,
    /// 全死且 meta 已确认落盘的 chunk (可复用).
    pub(super) free_chunks: Vec<PageKey>,
    /// free_chunks 的成员索引 (避免 O(k²) Vec::contains).
    pub(super) free_set: HashSet<PageKey>,
    /// 已提交 compact、等 meta 落盘确认的 chunk (延迟释放暂存).
    pub(super) pending_free: Vec<PageKey>,
    /// pending_free 的成员索引 (去重 O(1)).
    pub(super) pending_set: HashSet<PageKey>,
}

impl ChunkLiveness {
    /// vpid_slots 空槽哨兵.
    pub const EMPTY_VPID: u64 = u64::MAX;

    pub fn new() -> Self {
        Self::default()
    }

    /// 写路径: 新 pid 分配 (page 存活 +1), 并把 vpid 写入槽索引.
    pub fn on_page_alloc(&mut self, pid: PidLocation, vpid: u64) {
        let idx = chunk_index(pid.file_id(), pid.chunk_idx());
        self.ensure_capacity(idx + 1);
        let page_size = pid_page_size(&pid);
        let capacity = pages_per_chunk_for(page_size);
        let slot = pid.page_idx() as usize;
        assert!(slot < capacity, "page slot outside runtime chunk capacity");
        if self.live[idx] == 0 {
            self.chunk_page_sizes.insert(idx, page_size as u16);
            self.block_active[pid.file_id() as usize] += 1;
            self.live_chunk_count += 1;
        } else {
            debug_assert_eq!(self.chunk_page_sizes.get(&idx), Some(&(page_size as u16)));
        }
        let slots = self
            .vpid_slots
            .entry(idx)
            .or_insert_with(|| vec![Self::EMPTY_VPID; capacity]);
        debug_assert_eq!(slots.len(), capacity);
        slots[slot] = vpid;
        debug_assert!((self.live[idx] as usize) < capacity);
        self.live[idx] = self.live[idx].saturating_add(1);
    }

    /// 写路径: 旧 pid 死亡 (COW 覆盖 / delete). 减到 0 **不**直接进 free
    /// (延迟释放由 compact 提交流程走 pending_free; 自然死光的 chunk 由
    /// promote_dead_chunks 周期收割).
    pub fn on_page_dead(&mut self, pid: PidLocation) {
        let idx = chunk_index(pid.file_id(), pid.chunk_idx());
        if idx >= self.live.len() || self.live[idx] == 0 {
            debug_assert!(false, "on_page_dead on untracked chunk {:?}", pid);
            return; // 防御: 统计缺失时宁可少回收
        }
        let slot = pid.page_idx() as usize;
        let capacity = pages_per_chunk_for(pid_page_size(&pid));
        if let Some(slots) = self.vpid_slots.get_mut(&idx)
            && slot < capacity
        {
            slots[slot] = Self::EMPTY_VPID;
        }
        self.live[idx] -= 1;
        if self.live[idx] == 0 {
            let f = pid.file_id() as usize;
            self.block_active[f] = self.block_active[f].saturating_sub(1);
            self.live_chunk_count = self.live_chunk_count.saturating_sub(1);
            self.vpid_slots.remove(&idx); // 无活页 → 索引不再需要
            self.chunk_page_sizes.remove(&idx);
        }
    }

    /// ⭐ 重启反推: 遍历全量平坦 meta, 按 pid 聚合重建 live count.
    /// free_chunks 不在这里填 (由 caller 结合 pid 水位判断哪些 chunk 曾分配).
    pub fn rebuild_from_meta(&mut self, meta: &MetaCache) {
        self.live.clear();
        self.block_active.clear();
        self.live_chunk_count = 0;
        self.vpid_slots.clear();
        self.chunk_page_sizes.clear();
        self.free_chunks.clear();
        self.free_set.clear();
        self.pending_free.clear();
        self.pending_set.clear();
        for vpid in 0..meta.len() as u64 {
            if let Some(pid) = meta.peek(vpid)
                && pid.flags() & PID_ALIVE != 0
            {
                self.on_page_alloc(pid, vpid);
            }
        }
    }
}

impl ChunkLiveness {
    /// Runtime page size for a live chunk.
    pub fn chunk_page_size(&self, key: PageKey) -> Option<u16> {
        self.chunk_page_sizes
            .get(&chunk_index(key.file_id, key.chunk_idx))
            .copied()
    }

    /// 指定 chunk 的 vpid 槽索引 (槽 → vpid; EMPTY_VPID = 空). 越界 → None.
    pub fn vpid_slots(&self, key: PageKey) -> Option<&[u64]> {
        self.vpid_slots
            .get(&chunk_index(key.file_id, key.chunk_idx))
            .map(|v| v.as_slice())
    }

    /// 活跃 chunk 数 (live > 0), O(1).
    pub fn live_chunks(&self) -> usize {
        self.live_chunk_count
    }

    /// 曾分配过的 chunk 数 (水位; 含 free/pending/部分空).
    pub fn allocated_chunks(&self) -> usize {
        self.live.len()
    }

    /// 查询: 指定 chunk 的活页数 (越界 = 0).
    pub fn live_pages(&self, key: PageKey) -> u16 {
        self.live
            .get(chunk_index(key.file_id, key.chunk_idx))
            .copied()
            .unwrap_or(0)
    }

    /// 查询: free chunk 数 (测试/观测).
    pub fn free_count(&self) -> usize {
        self.free_chunks.len()
    }

    /// 查询: pending 数 (drain 判空用).
    pub fn pending_free_count(&self) -> usize {
        self.pending_free.len()
    }

    pub(super) fn ensure_capacity(&mut self, n: usize) {
        if n > self.live.len() {
            self.live.resize(n, 0);
        }
        let blocks = self.live.len().div_ceil(CHUNKS_PER_BLOCK);
        if blocks > self.block_active.len() {
            self.block_active.resize(blocks, 0);
        }
    }
}
