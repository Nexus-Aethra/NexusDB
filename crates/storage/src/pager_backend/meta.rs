use std::io;

use crate::pager::{MetaFlushBatch, Pager};

impl Pager {
    /// ⭐ Phase M3: 取 meta 子区异步刷盘批.
    ///
    /// **保序关键**: 仅在 meta_flush_due 且 data backlog 为空时取快照
    /// (有 in-flight data chunk 时绝不发 meta, data→meta 顺序不变);
    /// 同子区有在飞快照时由 MetaCache 去重 (防同 offset 乱序).
    pub fn take_meta_flush_batch(&mut self) -> Option<MetaFlushBatch> {
        if !self.meta_flush_due || self.flush_backlog() > 0 {
            return None;
        }
        // 串行化 meta 批次: 有在飞快照时不取新批 (前缀 promote 语义依赖
        // "快照覆盖 take 时刻的全部脏子区").
        if self.meta.in_flight_subrange_count() > 0 {
            return None;
        }
        self.meta_flush_due = false;
        // ⭐ P1: 记录 take 时刻的延迟释放前缀 — 快照成功后即使有新写入
        // (has_unflushed=true) 也可推进这些 free 的复用, 不再被全局清空门卡住.
        self.meta_flush_promote_prefix = self.liveness.pending_free_len();
        self.meta_flush_failed = false;
        let windows = self.meta.take_dirty_subrange_snapshots();
        // 有 dirty 因 in-flight 去重被跳过 → 保持 due, 收割后下轮再取
        if self.meta.dirty_count() > 0 {
            self.meta_flush_due = true;
        }
        if windows.is_empty() {
            // ⭐ G2/G4: 无脏 window 且无在飞 → meta 已是持久状态
            // (同步 flush 路径已刷过): 确认点语义同样成立,
            // 延迟释放可直接 promote + 回收全空 block.
            if !self.meta.has_unflushed() {
                self.liveness.promote_pending_free();
                self.maybe_drop_free_blocks();
            }
            return None; // 不发空批
        }
        Some(MetaFlushBatch {
            items: windows,
            mate_path: self.block_dir.join("page.mate"),
            io: self.io.clone(),
        })
    }

    /// ⭐ WAL (F60): meta 无未刷窗口 (= 上轮刷盘已全部持久化,
    /// sealed WAL 段可安全删除).
    pub fn meta_all_flushed(&self) -> bool {
        !self.meta.has_unflushed()
    }

    /// ⭐ P0: nowchunks 是否还有驻留页 (未落盘). WAL 删段必须同时满足
    /// meta 持久 + 无驻留页, 否则 meta 可能领先数据页 (crash 丢已确认写).
    pub fn has_dirty_nowchunks(&self) -> bool {
        !self.nowchunks.is_empty()
    }

    /// ⭐ Phase M3: 收割 meta 子区写盘结果.
    ///
    /// 全部子区确认后才 persist_pid_state (data→meta→pid.state 顺序闭环);
    /// 失败重标 dirty + 重新置位 due (下轮重试).
    pub fn complete_meta_flush(
        &mut self,
        window: u32,
        sub_start: u16,
        sub_len: u16,
        result: io::Result<()>,
    ) {
        let ok = result.is_ok();
        self.meta
            .complete_subrange_flush(window, sub_start, sub_len, ok);
        if !ok {
            self.meta_flush_failed = true;
            self.meta_flush_due = true;
            return;
        }
        if self.meta.in_flight_subrange_count() > 0 {
            return; // 本批还有其它子区在飞, 等最后一块
        }
        // ⭐ P1: 本批快照已全部确认 → take 时刻的延迟释放前缀可复用
        // (即使期间有新写入让 has_unflushed 仍为 true).
        if !self.meta_flush_failed {
            let prefix = self.meta_flush_promote_prefix;
            if prefix > 0 {
                self.liveness.promote_pending_free_prefix(prefix);
            }
            self.maybe_drop_free_blocks();
        }
        self.meta_flush_promote_prefix = 0;
        self.meta_flush_failed = false;
        if !self.meta.has_unflushed() {
            self.persist_pid_state();
            // ⭐ G2: meta 已全部持久 → compact 延迟释放的 src chunk 可复用
            self.liveness.promote_pending_free();
            // ⭐ G4: 全空 block 回收 (unlink, 低频)
            self.maybe_drop_free_blocks();
        }
    }
}
