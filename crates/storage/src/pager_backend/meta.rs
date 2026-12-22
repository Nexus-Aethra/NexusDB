use std::io;

use crate::meta_cache::{META_LOG_BATCH_ENTRIES, MetaLogDone, MetaMergeDone};
use crate::pager::{MetaFlushBatch, MetaLogJob, MetaMergePart, Pager};

use super::env::{meta_log_drain_interval_ms, meta_log_merge_bytes, meta_log_merge_interval_ms};

impl Pager {
    /// ⭐ Phase M3: 取 meta 子区异步刷盘批.
    ///
    /// **保序关键**: 仅在 meta_flush_due 且 data backlog 为空时取快照
    /// (有 in-flight data chunk 时绝不发 meta, data→meta 顺序不变);
    /// 同子区有在飞快照时由 MetaCache 去重 (防同 offset 乱序).
    pub fn take_meta_flush_batch(&mut self) -> Option<MetaFlushBatch> {
        if self.meta.log_enabled() {
            return None; // log 模式走 take_meta_log_job
        }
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

    // ---------------------------------------------------------------
    // ⭐ meta log (实验): 异步 append / 合并
    // ---------------------------------------------------------------

    /// ⭐ meta log (实验): 本 Pager 是否运行在日志模式 (测试/诊断).
    pub fn meta_log_enabled(&self) -> bool {
        self.meta.log_enabled()
    }

    /// 取 meta log 异步作业. 两种作业共用同一在飞槽 (append 或 merge):
    /// - `Append`: pending 缓冲 → 日志追加 (1s 节奏, 对齐 WAL periodic)
    /// - `Merge`: 先 append pending, 再把脏子区写进 page.mate, 成功后删段
    ///
    /// **保序**: data backlog 非空不取 (data→meta 顺序不变); 单在飞作业
    /// 保证日志写入顺序 = 文件顺序 (append 乱序会让重放读到旧值).
    pub fn take_meta_log_job(&mut self) -> Option<MetaLogJob> {
        if !self.meta.log_enabled() {
            return None;
        }
        // ⭐ 空闲回收 tick: 负载结束后没有新作业触发完成回调, 最后一批
        // "延迟释放" 会永远等不到 promote → block 不回收. 这里在没有在飞
        // 作业且 pending 已清空时周期性补一次 (500ms 节流).
        self.maybe_idle_reclaim();
        if self.meta.log_busy() {
            return None;
        }
        if self.flush_backlog() > 0 {
            return None;
        }
        let pending = self.meta.pending_len();
        let promote_prefix = self.liveness.pending_free_len();
        let merge_wanted = self.meta.dirty_count() > 0
            && (self.meta.log_unmerged_bytes() >= meta_log_merge_bytes()
                || self.last_meta_log_merge.elapsed().as_millis()
                    >= meta_log_merge_interval_ms() as u128);
        if merge_wanted {
            let mate_path = self.block_dir.join("page.mate");
            if let Some(mb) = self.meta.take_merge_batch(mate_path, promote_prefix) {
                self.last_meta_log_merge = std::time::Instant::now();
                self.last_meta_log_drain = std::time::Instant::now();
                return Some(MetaLogJob {
                    log: mb.log,
                    merge: Some(MetaMergePart {
                        items: mb.items,
                        segments: mb.segments,
                        mate_path: mb.mate_path,
                        promote_prefix: mb.promote_prefix,
                    }),
                    io: self.io.clone(),
                });
            }
        }
        let drain_wanted = pending > 0
            && (self.last_meta_log_drain.elapsed().as_millis()
                >= meta_log_drain_interval_ms() as u128
                || pending >= META_LOG_BATCH_ENTRIES);
        if drain_wanted && let Some(b) = self.meta.take_log_batch(promote_prefix) {
            self.last_meta_log_drain = std::time::Instant::now();
            return Some(MetaLogJob {
                log: Some(b),
                merge: None,
                io: self.io.clone(),
            });
        }
        None
    }

    /// 收割 append 作业.
    pub fn complete_meta_log_append(&mut self, done: MetaLogDone, result: io::Result<()>) {
        let ok = result.is_ok();
        let promote_prefix = done.promote_prefix;
        self.meta.complete_log_append(done, ok);
        if ok && promote_prefix > 0 {
            // ⭐ 本批已覆盖这些延迟释放所依赖的映射 → 立即复用 (无需等全清空)
            self.liveness.promote_pending_free_prefix(promote_prefix);
            self.maybe_drop_free_blocks();
        }
        self.after_meta_log_progress();
    }

    /// 收割合并作业 (日志追加 + mate 子区写).
    pub fn complete_meta_merge(
        &mut self,
        done: MetaMergeDone,
        log_ok: bool,
        mate_result: io::Result<()>,
    ) {
        let mate_ok = mate_result.is_ok();
        let promote_prefix = done.promote_prefix;
        self.meta.complete_merge(done, log_ok, mate_ok);
        if mate_ok && log_ok && promote_prefix > 0 {
            self.liveness.promote_pending_free_prefix(promote_prefix);
            self.maybe_drop_free_blocks();
        }
        self.after_meta_log_progress();
    }

    /// meta 全部持久 (含 pending 清空) → 推进 pid.state + 释放延迟复用.
    fn after_meta_log_progress(&mut self) {
        if !self.meta.has_unflushed() {
            self.persist_pid_state();
            self.liveness.promote_pending_free();
            self.maybe_drop_free_blocks();
        }
    }

    /// ⭐ meta log: 空闲回收 tick (500ms 节流).
    ///
    /// 仅当无在飞日志作业且 pending 已清空 (= 全部变更已在日志/mate 中持久)
    /// 时执行; 解决负载结束后最后一批 delayed-free 无人 promote 的问题.
    fn maybe_idle_reclaim(&mut self) {
        let debug = std::env::var("NEXUSDB_META_LOG_DEBUG").is_ok_and(|v| v == "1");
        if self.meta.log_busy() || self.meta.has_unflushed() {
            if debug && self.last_idle_reclaim.elapsed().as_millis() >= 1000 {
                self.last_idle_reclaim = std::time::Instant::now();
                eprintln!(
                    "[meta_log] reclaim skip: busy={} unflushed={} pending={} dirty={} unmerged={}",
                    self.meta.log_busy(),
                    self.meta.has_unflushed(),
                    self.meta.pending_len(),
                    self.meta.dirty_count(),
                    self.meta.log_unmerged_bytes()
                );
            }
            return;
        }
        if self.last_idle_reclaim.elapsed().as_millis() < 500 {
            return;
        }
        self.last_idle_reclaim = std::time::Instant::now();
        if debug {
            eprintln!(
                "[meta_log] reclaim run: free_files={} pending_free={}",
                self.liveness.free_files().len(),
                self.liveness.pending_free_len()
            );
        }
        self.liveness.promote_pending_free();
        self.maybe_drop_free_blocks();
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
