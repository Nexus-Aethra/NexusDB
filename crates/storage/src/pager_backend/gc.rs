use std::io;

use crate::pager::{
    COMPACT_MIN_INTERVAL_MS, GC_DEBT_MIN_EXTRA_CHUNKS, GC_DEBT_RATIO, GcStats, Pager,
};

impl Pager {
    /// GC 观测快照 (诊断/测试).
    pub fn gc_stats(&self) -> GcStats {
        GcStats {
            allocated_chunks: self.liveness.allocated_chunks(),
            live_chunks: self.liveness.live_chunks(),
            free_chunks: self.liveness.free_count(),
            pending_free: self.liveness.pending_free_len(),
        }
    }

    /// ⭐ P1: 空间债务是否超阈值 — 负载期允许低频 compact 的判据.
    ///
    /// allocated ≥ max(live*2, live+8): 死/空 chunk 占比足够高, 回收有净收益.
    pub fn gc_debt_exceeded(&self) -> bool {
        let allocated = self.liveness.allocated_chunks();
        let live = self.liveness.live_chunks();
        allocated
            >= live
                .saturating_mul(GC_DEBT_RATIO)
                .max(live + GC_DEBT_MIN_EXTRA_CHUNKS)
    }

    /// ⭐ G4: 回收全空 block 文件.
    ///
    /// 候选 = free_chunks 中出现过的 file 且 block_active == 0 (无任何活页,
    /// 隐含无 nowchunks/pending/in_flight 项 — 驻留页在 alloc 时已计活);
    /// 排除当前写入 file 与 bump 预定 file. 顺序: 逐出 fd → unlink →
    /// **成功后才清 free list/活性位**.
    /// unlink 失败保留候选 (下轮重试); 旧实现先清 free list 再 unlink,
    /// 失败后该 file 不再是候选 → 永久泄漏.
    /// META block (file 0) 因 MetaPage 永活天然不会全空.
    pub(crate) fn maybe_drop_free_blocks(&mut self) {
        let (cur_file, _, _) = self.pid_alloc.current();
        let active_files: std::collections::HashSet<u32> = self
            .pid_alloc
            .active_chunks()
            .into_iter()
            .map(|(file_id, _)| file_id)
            .collect();
        for file_id in self.liveness.free_files() {
            if file_id == cur_file
                || file_id == self.pid_bump_next.0
                || active_files.contains(&file_id)
            {
                continue;
            }
            if !self.liveness.block_fully_free(file_id) {
                continue;
            }
            let path = self.io.block_path(&self.block_dir, file_id);
            if !path.exists() {
                // 文件不存在 (从未落盘过): 只清内存状态
                self.liveness.drain_free_chunks_of_file(file_id);
                self.liveness.forget_block(file_id);
                continue;
            }
            // 不再复用该 file 的 chunk → 逐出 fd (必须在 unlink 前,
            // 防后续写打到已删除 inode) → unlink
            self.io.evict_path(&path);
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    self.liveness.drain_free_chunks_of_file(file_id);
                    self.liveness.forget_block(file_id);
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    self.liveness.drain_free_chunks_of_file(file_id);
                    self.liveness.forget_block(file_id);
                }
                Err(e) => {
                    // 保留 free list / 活性位 = 保留候选, 下轮重试
                    eprintln!(
                        "[pager] drop block {} failed (will retry next round): {e}",
                        path.display()
                    );
                }
            }
        }
    }

    // =================================================================
    // ⭐ G2: chunk compact — 死槽填充 + CAS 提交 (两阶段协程)
    // =================================================================

    /// G2: 是否有 compact 在飞 (drain/观测用).
    pub fn compact_inflight(&self) -> bool {
        self.compact_inflight
    }

    /// G5: 测试 helper — 重置节流窗口 (让下一次 start_compact 立即可触发).
    pub fn reset_compact_throttle(&mut self) {
        self.last_compact_time = std::time::Instant::now()
            .checked_sub(std::time::Duration::from_millis(COMPACT_MIN_INTERVAL_MS))
            .unwrap_or_else(std::time::Instant::now);
    }

    /// ⭐ B-drain: 显式请求排空指定 block (测试/未来管理命令用;
    /// 自动路径由 complete_compact 尾部的候选选择触发).
    pub fn request_block_drain(&mut self, file_id: u32) {
        self.drain_block_target = Some(file_id);
    }

    /// B-drain: 当前排空目标 (观测用).
    pub fn drain_block_target(&self) -> Option<u32> {
        self.drain_block_target
    }
}
