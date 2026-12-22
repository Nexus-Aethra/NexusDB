use crate::types::{CHUNKS_PER_BLOCK, PageKey};

use super::state::ChunkLiveness;

impl ChunkLiveness {
    /// compact 提交: src chunk 进延迟释放暂存 (等 meta 确认).
    pub fn stage_pending_free(&mut self, key: PageKey) {
        if self.pending_set.insert(key) {
            self.pending_free.push(key);
        }
    }

    /// ⭐ G4: 收割自然死光的 chunk (live==0 但从未经 compact 释放).
    ///
    /// COW/delete 路径可能把 chunk 减到全死而不经 compact; 这些 chunk
    /// 不收割就永远不进 free list. 返回候选 (caller 负责 exclude 驻留/
    /// active 后 stage). 已在 pending/free 的跳过.
    pub fn collect_dead_chunks(&self, exclude: &dyn Fn(PageKey) -> bool) -> Vec<PageKey> {
        let mut out = Vec::new();
        for (idx, &l) in self.live.iter().enumerate() {
            if l != 0 {
                continue;
            }
            let key = PageKey {
                file_id: (idx / CHUNKS_PER_BLOCK) as u32,
                chunk_idx: (idx % CHUNKS_PER_BLOCK) as u8,
            };
            if exclude(key) || self.pending_set.contains(&key) || self.free_set.contains(&key) {
                continue;
            }
            out.push(key);
        }
        out
    }

    /// ⭐ meta window 全部确认落盘后调用: pending → free (可复用).
    pub fn promote_pending_free(&mut self) {
        for key in self.pending_free.drain(..) {
            self.pending_set.remove(&key);
            if self.free_set.insert(key) {
                self.free_chunks.push(key);
            }
        }
    }

    /// ⭐ meta log: 只 promote 前 n 个 pending_free.
    ///
    /// 语义: 这 n 个 chunk 的释放所依赖的映射已被"本批日志 append"覆盖
    /// (调用方保证), 因此可以立即复用; 其余留在 pending 等下一批.
    pub fn promote_pending_free_prefix(&mut self, n: usize) {
        let n = n.min(self.pending_free.len());
        for key in self.pending_free.drain(..n) {
            self.pending_set.remove(&key);
            if self.free_set.insert(key) {
                self.free_chunks.push(key);
            }
        }
    }

    /// ⭐ P3 重启恢复: 已分配水位内 live==0 的 chunk 直接标记 free
    /// (排除 META chunk / 当前写入 chunk; 调用方保证 mate 是可信 checkpoint).
    pub fn recover_free_chunks_below(
        &mut self,
        high_water: usize,
        exclude: impl Fn(usize) -> bool,
    ) {
        self.ensure_capacity(high_water);
        for idx in 0..high_water.min(self.live.len()) {
            if self.live[idx] != 0 || exclude(idx) {
                continue;
            }
            let key = PageKey {
                file_id: (idx / CHUNKS_PER_BLOCK) as u32,
                chunk_idx: (idx % CHUNKS_PER_BLOCK) as u8,
            };
            if self.free_set.insert(key) {
                self.free_chunks.push(key);
            }
        }
    }

    /// 是否在 free list 中 (测试/诊断).
    pub fn is_free(&self, key: PageKey) -> bool {
        self.free_set.contains(&key)
    }

    /// 延迟释放队列长度 (诊断/回收 tick 用).
    pub fn pending_free_len(&self) -> usize {
        self.pending_free.len()
    }

    /// 取一个可复用 chunk (G3: pid_alloc rotate 时优先用).
    pub fn pop_free_chunk(&mut self) -> Option<PageKey> {
        let key = self.free_chunks.pop()?;
        self.free_set.remove(&key);
        Some(key)
    }

    /// G4: 移除并返回属于 file_id 的全部 free chunk (block unlink 前调用).
    pub fn drain_free_chunks_of_file(&mut self, file_id: u32) -> Vec<PageKey> {
        let (of_file, rest): (Vec<_>, Vec<_>) = self
            .free_chunks
            .drain(..)
            .partition(|k| k.file_id == file_id);
        for k in &of_file {
            self.free_set.remove(k);
        }
        self.free_chunks = rest;
        of_file
    }

    /// G4: free_chunks 中出现过的 file 集合 (block 回收候选).
    pub fn free_files(&self) -> Vec<u32> {
        let mut files: Vec<u32> = self.free_chunks.iter().map(|k| k.file_id).collect();
        files.sort_unstable();
        files.dedup();
        files
    }

    /// block 内已无活跃 chunk (可回收判定的必要条件).
    pub fn block_fully_free(&self, file_id: u32) -> bool {
        self.block_active
            .get(file_id as usize)
            .map(|&n| n == 0)
            .unwrap_or(false)
    }

    /// G4: block unlink 后清位 (该 file 的 live 槽清零).
    pub fn forget_block(&mut self, file_id: u32) {
        let start = file_id as usize * CHUNKS_PER_BLOCK;
        for idx in start..(start + CHUNKS_PER_BLOCK).min(self.live.len()) {
            self.live[idx] = 0;
            self.vpid_slots.remove(&idx);
            self.chunk_page_sizes.remove(&idx);
        }
        if let Some(a) = self.block_active.get_mut(file_id as usize) {
            *a = 0;
        }
    }
}
