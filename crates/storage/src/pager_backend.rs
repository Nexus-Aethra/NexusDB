//! Pager 异步落盘 + compact 后台方法 (拆自 pager.rs).
//!
//! flush 组: 收割 WriteQueue / meta window 异步落盘作业 (`FlushBatch`/`MetaFlushBatch`),
//! compact 组: chunk 垃圾回收 (`start_compact` → `analyze_compact_read` → `complete_compact`),
//! 以及 block 排空 (`request_block_drain`).

use std::io;
use std::rc::Rc;

use crate::meta_cache::{META_LOG_BATCH_ENTRIES, MetaLogDone, MetaMergeDone};
use crate::pager::{
    BLOCK_DRAIN_ACTIVE_THRESHOLD, COMPACT_LIVE_THRESHOLD, COMPACT_MIN_INTERVAL_MS, CompactLayout,
    CompactReadDone, CompactReadJob, CompactWriteJob, FlushBatch, GC_DEBT_MIN_EXTRA_CHUNKS,
    GC_DEBT_RATIO, GcStats, META_LOG_DRAIN_INTERVAL_MS, META_LOG_MERGE_BYTES,
    META_LOG_MERGE_INTERVAL_MS, MetaFlushBatch, MetaLogJob, MetaMergePart, Pager,
    count_valid_pages, gc_debug, next_bump_chunk, parse_page_vpid,
};

/// 环境变量覆盖 (测试/调优): `NEXUSDB_META_LOG_DRAIN_MS` /
/// `NEXUSDB_META_LOG_MERGE_MS` / `NEXUSDB_META_LOG_MERGE_BYTES`.
fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

fn meta_log_drain_interval_ms() -> u64 {
    use std::sync::OnceLock;
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| env_u64("NEXUSDB_META_LOG_DRAIN_MS", META_LOG_DRAIN_INTERVAL_MS))
}

fn meta_log_merge_interval_ms() -> u64 {
    use std::sync::OnceLock;
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| env_u64("NEXUSDB_META_LOG_MERGE_MS", META_LOG_MERGE_INTERVAL_MS))
}

fn meta_log_merge_bytes() -> u64 {
    use std::sync::OnceLock;
    static V: OnceLock<u64> = OnceLock::new();
    *V.get_or_init(|| env_u64("NEXUSDB_META_LOG_MERGE_BYTES", META_LOG_MERGE_BYTES))
}
use crate::types::{PAGE_SIZE, PageKey, PidLocation, pages_per_chunk_for};

impl Pager {
    pub fn take_flush_batches(&mut self) -> Vec<FlushBatch> {
        self.take_flush_batches_limited(usize::MAX)
    }

    /// Take at most `max_chunks` pending data snapshots for asynchronous
    /// admission.  Limiting admission does not change ordering or durability:
    /// unselected keys stay in `write_queue`, and selected keys still move to
    /// `in_flight` before their coroutine is spawned.
    pub fn take_flush_batches_limited(&mut self, max_chunks: usize) -> Vec<FlushBatch> {
        if max_chunks == 0 {
            return Vec::new();
        }
        let pending_keys = self.write_queue.pending_keys();
        // 按 file_id 分组 (保持 key 顺序; 单 shard 通常只有 1 个 file)
        type FileGroup = (u32, Vec<(PageKey, Rc<Vec<u8>>)>);
        let mut batches: Vec<FileGroup> = Vec::new();
        let mut admitted = 0usize;
        for key in pending_keys {
            if admitted >= max_chunks {
                break;
            }
            if self.in_flight.contains_key(&key) {
                continue; // 同 key 在写, 新快照等下轮
            }
            if let Some(bytes) = self.write_queue.take_pending(key) {
                let rc = Rc::new(bytes);
                self.in_flight.insert(key, rc.clone());
                admitted += 1;
                match batches.iter_mut().find(|(fid, _)| *fid == key.file_id) {
                    Some((_, items)) => items.push((key, rc)),
                    None => batches.push((key.file_id, vec![(key, rc)])),
                }
            }
        }
        batches
            .into_iter()
            .map(|(_, items)| FlushBatch {
                items,
                dir: self.block_dir.clone(),
                io: self.io.clone(),
            })
            .collect()
    }

    /// ⭐ 异步落盘: 协程完成后的收割回调 (shard 主循环调用).
    ///
    /// - 成功: 移出 in-flight, 字节迁入 chunk_list;
    ///   若 in-flight 归零且无 pending → 置位 meta_flush_due (下轮异步刷 meta,
    ///   data→meta 顺序保证; 不再在收割路径同步 fsync page.mate)
    /// - 失败: 重新入 pending 下轮重试, meta 不前进
    pub fn complete_flush(&mut self, key: PageKey, result: io::Result<()>) -> io::Result<()> {
        let Some(rc) = self.in_flight.remove(&key) else {
            return Ok(()); // 防御: 未知 key
        };
        match result {
            Ok(()) => {
                let bytes = Rc::try_unwrap(rc).unwrap_or_else(|rc| (*rc).clone());
                // ⭐ 修复 (2026-08-02): 若同 key 有更新版本在 pending 或 in_flight 中,
                // 说明本次落盘的快照已过时. 不插入 chunk_list, 避免旧快照遮蔽
                // 读路径 (nowchunks miss → pending miss → chunk_list 命中旧数据).
                // 场景: periodic_flush 快照 A(1页) 先写盘完成, 但 swap 的 B(64页)
                // 已被 take_flush_batches 取走到 in_flight; 此时 pending 为空但
                // in_flight 有 B, 必须也跳过 A 的插入.
                if self.write_queue.peek_chunk_pending(key).is_some()
                    || self.in_flight.contains_key(&key)
                {
                    // 过时快照: 丢弃 (不写 chunk_list)
                } else {
                    // ⭐ 修复 (2026-08-02, bad page type 根因):
                    // 插入前比较有效页数——仅当新数据的有效页数 >= chunk_list
                    // 中已有版本时才替换. 防止 maybe_periodic_flush 产生的
                    // 中间快照 (4/14/59 页) 覆盖 swap 的完整快照 (64 页).
                    let new_valid = count_valid_pages(&bytes);
                    let should_insert = if let Some(existing) = self.chunk_list.peek(&key.into()) {
                        let old_valid = count_valid_pages(&existing);
                        new_valid >= old_valid
                    } else {
                        true
                    };
                    if should_insert {
                        self.chunk_list.insert_from_write_queue(key, bytes);
                    }
                }
                // 本批全部确认落盘且无待提交快照 → meta 可安全异步刷
                if self.in_flight.is_empty() && self.write_queue.pending_keys().is_empty() {
                    self.meta_flush_due = true;
                }
            }
            Err(e) => {
                let bytes = Rc::try_unwrap(rc).unwrap_or_else(|rc| (*rc).clone());
                self.write_queue
                    .enqueue(crate::chunk_writer::WriteHandle::new(key, bytes));
                return Err(e);
            }
        }
        Ok(())
    }

    /// 异步落盘: 是否有写盘中的 chunk.
    pub fn has_inflight(&self) -> bool {
        !self.in_flight.is_empty()
    }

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

    /// 异步落盘: 写盘中 + 待提交的 chunk 总数 (测试/背压观察).
    /// 注意: 不含 meta backlog (背压阈值只看 data chunk).
    pub fn flush_backlog(&self) -> usize {
        self.in_flight.len() + self.write_queue.pending_keys().len()
    }

    /// ⭐ Phase M3: 含 meta 的全部异步 backlog (drain/close 判空用).
    /// data in-flight/pending + meta due/dirty/in-flight + compact 在飞
    /// 全部排空才算真正空闲.
    pub fn total_async_backlog(&self) -> usize {
        self.flush_backlog()
            + if self.meta.log_enabled() {
                // log 模式: 在飞 append/merge (pending 缓冲不算 backlog —
                // flush()/close 可同步 drain, 避免关停空转 1s)
                self.meta.log_inflight_count() + self.meta.in_flight_subrange_count()
            } else {
                self.meta.in_flight_subrange_count()
                    + (self.meta_flush_due && self.meta.has_unflushed()) as usize
            }
            + self.compact_inflight as usize
    }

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

    /// ⭐ G2 阶段 1 (同步): 选 victim, 构造读作业 (协程读 src+dst chunk 字节).
    ///
    /// 触发条件由 caller 保证 (data backlog == 0); 同时至多 1 个 compact 在飞.
    /// victim 排除: 当前 active chunk / nowchunks 驻留 / write_queue pending /
    /// data in-flight / MetaPage 固定 chunk (file 0, chunk 0).
    pub fn start_compact(&mut self) -> Option<CompactReadJob> {
        if self.compact_inflight {
            return None;
        }
        // ⭐ G5: 节流 — 后台回收对实时性不敏感, 限频避免与前台抢 IO 带宽
        if self.last_compact_time.elapsed().as_millis() < COMPACT_MIN_INTERVAL_MS as u128 {
            return None;
        }
        self.last_compact_time = std::time::Instant::now();
        let (cur_file, cur_chunk, _) = self.pid_alloc.current();
        let mut excluded: std::collections::HashSet<PageKey> =
            self.write_queue.pending_keys().into_iter().collect();
        excluded.extend(self.in_flight.keys().copied());
        excluded.extend(self.nowchunks.resident_keys());
        excluded.insert(PageKey {
            file_id: cur_file,
            chunk_idx: cur_chunk,
        });
        for (file_id, chunk_idx) in self.pid_alloc.active_chunks() {
            excluded.insert(PageKey { file_id, chunk_idx });
        }
        excluded.insert(PageKey {
            file_id: 0,
            chunk_idx: 0,
        }); // META 固定位置

        // ⭐ G4: 顺带收割自然死光的 chunk (COW 减到全死不经 compact 的).
        // 排除未分配区: tuple >= bump 水位的 chunk 从未分配过 (live 数组懒
        // 扩容的 0 项), 误收割会与未来 bump 分配重叠.
        let bump = self.pid_bump_next;
        let dead: Vec<PageKey> = self
            .liveness
            .collect_dead_chunks(&|k| excluded.contains(&k) || (k.file_id, k.chunk_idx) >= bump);
        if !dead.is_empty() {
            for key in dead {
                self.chunk_list.invalidate(&key.into());
                self.liveness.stage_pending_free(key);
            }
            self.meta_flush_due = true; // 推动 meta 确认 → promote
        }

        // ⭐ B-drain: 排空模式优先 — 目标 block 内逐 chunk 迁出
        // (无视 live 阈值: 为腾空整个 block, 中等活度 chunk 也搬).
        // 每轮只迁一个 chunk (状态机分片), 不长占运行时.
        if let Some(f) = self.drain_block_target {
            if self.liveness.block_fully_free(f) {
                // 目标达成: 全死 block 由确认点的 maybe_drop_free_blocks 回收
                self.drain_block_target = None;
            } else if let Some(src) = self
                .liveness
                .pick_src_in_block(f, &|k| excluded.contains(&k))
            {
                let need = self.liveness.live_pages(src) as usize;
                let page_size = self
                    .liveness
                    .chunk_page_size(src)
                    .unwrap_or(PAGE_SIZE as u16) as usize;
                // dst: 优先全局同页大小死槽宿主 (排除目标 block 自身); 无宿主兑底
                // 开 bump 新 chunk (fresh: 磁盘无内容, 所有槽可用)
                let (dst, dst_fresh) =
                    match self.liveness.pick_dst_for_page_size(page_size, need, &|k| {
                        excluded.contains(&k) || k.file_id == f
                    }) {
                        Some(d) => (d, false),
                        None => {
                            let t = self.pid_bump_next;
                            self.pid_bump_next = next_bump_chunk(t.0, t.1);
                            (
                                PageKey {
                                    file_id: t.0,
                                    chunk_idx: t.1,
                                },
                                true,
                            )
                        }
                    };
                let layout = self.scan_compact_layout(src, dst);
                self.compact_inflight = true;
                return Some(CompactReadJob {
                    dst,
                    src,
                    dst_fresh,
                    layout,
                    page_size,
                    dir: self.block_dir.clone(),
                    io: self.io.clone(),
                });
            }
            // src 全被排除 (驻留/在飞): 保留 target 下轮再试, 本轮走普通 pick
        }

        let (dst, src) = self
            .liveness
            .pick_compact_victims(COMPACT_LIVE_THRESHOLD, &|k| excluded.contains(&k))?;
        let page_size = self
            .liveness
            .chunk_page_size(src)
            .unwrap_or(PAGE_SIZE as u16) as usize;
        let layout = self.scan_compact_layout(src, dst);
        self.compact_inflight = true;
        Some(CompactReadJob {
            dst,
            src,
            dst_fresh: false,
            layout,
            page_size,
            dir: self.block_dir.clone(),
            io: self.io.clone(),
        })
    }

    /// ⭐ compact 判活布局: 按 per-chunk vpid 槽索引只扫 src/dst 各 64 槽,
    /// 每个 vpid 点查 meta 复核 (防索引滞后/墓碑); 不再全扫整张 meta.
    fn scan_compact_layout(&self, src: PageKey, dst: PageKey) -> CompactLayout {
        let page_size = self
            .liveness
            .chunk_page_size(src)
            .or_else(|| self.liveness.chunk_page_size(dst))
            .unwrap_or(PAGE_SIZE as u16) as usize;
        let capacity = pages_per_chunk_for(page_size);
        let mut src_live: Vec<(u64, PidLocation, u16)> = Vec::new();
        let mut dst_alive = vec![false; capacity];
        for (key, is_src) in [(src, true), (dst, false)] {
            let Some(slots) = self.liveness.vpid_slots(key) else {
                continue;
            };
            for (slot, &vpid) in slots.iter().enumerate() {
                if vpid == crate::chunk_liveness::ChunkLiveness::EMPTY_VPID {
                    continue;
                }
                let Some(cur) = self.meta.peek(vpid) else {
                    continue; // 墓碑/已释放
                };
                if cur.flags() & crate::types::PID_ALIVE == 0 {
                    continue;
                }
                if cur.file_id() != key.file_id
                    || cur.chunk_idx != key.chunk_idx
                    || cur.page_idx() as usize != slot
                {
                    continue; // 索引滞后: 当前映射已不指向该槽
                }
                if is_src {
                    src_live.push((vpid, cur, slot as u16));
                } else {
                    dst_alive[slot] = true;
                }
            }
        }
        CompactLayout {
            src_live,
            dst_alive,
            page_size,
        }
    }

    /// ⭐ G2 阶段 2 (同步, 收割读完成后): 组装写作业.
    ///
    /// 判活布局 (`CompactLayout`) 已在 `start_compact` 时由一次 meta 扫描得到;
    /// 读协程只读 `layout.src_live` 的 16KB 活页. 这里不再扫 meta、不再读
    /// 整 1MB src chunk. CAS 仍在阶段 3 逐 vpid 复核.
    pub fn analyze_compact_read(&mut self, done: CompactReadDone) -> Option<CompactWriteJob> {
        let CompactReadDone {
            dst,
            src,
            dst_fresh,
            layout,
            items,
        } = done;
        let src_pages = match items {
            Ok(v) => v,
            Err(_) => {
                self.compact_inflight = false;
                return None; // 读失败: 无副作用, 下轮重试
            }
        };
        let CompactLayout {
            src_live,
            dst_alive,
            page_size,
        } = layout;
        if src_pages.len() != src_live.len() {
            self.compact_inflight = false;
            return None; // 防御: 读回页数与布局不一致
        }
        // ⭐ 排查日志 (NLOG_GC_DEBUG=1): header 候选法与 meta SoT 的差异.
        if gc_debug() {
            for ((vpid, _, slot), (_, bytes)) in src_live.iter().zip(&src_pages) {
                let header_says_alive = parse_page_vpid(bytes, 0).is_some_and(|hv| hv == *vpid);
                if !header_says_alive {
                    eprintln!(
                        "[GC_DEBUG] src {:?} slot {} vpid {} alive-in-meta but header disagrees (page_type={}) — old logic would DROP it",
                        src, slot, vpid, bytes[4]
                    );
                }
            }
        }
        if src_live.is_empty() {
            // src 已全死 (并发 COW 减到位): 直接延迟释放, 无需写盘
            self.compact_inflight = false;
            self.chunk_list.invalidate(&src.into());
            self.liveness.stage_pending_free(src);
            self.meta_flush_due = true; // 推动 meta 确认 → promote
            return None;
        }
        // dst 死槽 = 布局中未被活页占用的槽 (fresh dst 天然全死槽)
        let mut dead_slots: Vec<u16> = Vec::new();
        for (i, alive) in dst_alive.iter().enumerate() {
            if !alive {
                dead_slots.push(i as u16);
            }
        }
        if dead_slots.len() < src_live.len() {
            self.compact_inflight = false;
            return None;
        }
        let mut moves: Vec<(u64, PidLocation, u16)> = Vec::with_capacity(src_live.len());
        let mut out_items: Vec<(u16, Vec<u8>)> = Vec::with_capacity(src_live.len());
        for (((vpid, src_pid, src_slot), dst_slot), (read_slot, bytes)) in
            src_live.into_iter().zip(dead_slots).zip(src_pages)
        {
            debug_assert_eq!(read_slot, src_slot);
            if bytes.len() != page_size {
                self.compact_inflight = false;
                return None;
            }
            out_items.push((dst_slot, bytes));
            moves.push((vpid, src_pid, dst_slot));
        }
        Some(CompactWriteJob {
            dst,
            src,
            dst_fresh,
            items: out_items,
            moves,
            dir: self.block_dir.clone(),
            io: self.io.clone(),
        })
    }

    /// ⭐ G2 阶段 3 (同步, 收割写完成后): CAS 提交.
    ///
    /// 逐 vpid 校验 `meta 仍指向 src_pid` 才改写 (防回滚 IO 期间的并发 COW 写);
    /// miss 跳过 (页已死, live 已由 COW 路径递减). 提交后 src 入延迟释放,
    /// meta window 确认后才可复用 (data→meta 顺序同构).
    pub fn complete_compact(
        &mut self,
        dst: PageKey,
        src: PageKey,
        moves: Vec<(u64, PidLocation, u16)>,
        result: io::Result<()>,
    ) {
        self.compact_inflight = false;
        if result.is_err() {
            return; // A 死槽半写无害 (meta 未指向), 下轮重试
        }
        let mut migrated = 0usize;
        for (vpid, src_pid, dst_slot) in moves {
            // CAS: IO 期间被用户 COW 覆盖的页跳过
            if self.meta.read(vpid) != Some(src_pid) {
                continue;
            }
            let dst_pid = PidLocation {
                file_id: dst.file_id,
                chunk_idx: dst.chunk_idx,
                page_idx: dst_slot,
                flags: src_pid.flags(), // 保留原 flags (不改变页状态语义)
            };
            self.meta.write(vpid, dst_pid);
            self.liveness.on_page_dead(src_pid);
            self.liveness.on_page_alloc(dst_pid, vpid);
            migrated += 1;
        }
        // 旧缓存副本失效: dst 缺迁入页, src 即将释放
        self.chunk_list.invalidate(&dst.into());
        self.chunk_list.invalidate(&src.into());
        if self.liveness.live_pages(src) == 0 {
            self.liveness.stage_pending_free(src);
        }
        if migrated > 0 || self.meta.dirty_count() > 0 {
            self.meta_flush_due = true;
        }
        // ⭐ B-drain: chunk compact 完成后验收 — 无在进行目标时,
        // 全扫 block_active (“最小堆”惰性实现) 选活跃度最低的半空 block
        // 进入排空模式 (排除 active/bump/META file).
        if self.drain_block_target.is_none() {
            let (cur_file, _, _) = self.pid_alloc.current();
            let bump_file = self.pid_bump_next.0;
            let active_files: std::collections::HashSet<u32> = self
                .pid_alloc
                .active_chunks()
                .into_iter()
                .map(|(file_id, _)| file_id)
                .collect();
            self.drain_block_target =
                self.liveness
                    .pick_block_drain_candidate(BLOCK_DRAIN_ACTIVE_THRESHOLD, &|file| {
                        file == cur_file
                            || file == bump_file
                            || file == 0
                            || active_files.contains(&file)
                    });
        }
    }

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

    /// ⭐ 自动持久化: 驱动 WriteQueue 落盘.
    /// 遍历 pending chunks, 异步写盘, 完成后移入 chunk_list.
    /// ⭐ 关键: 全部 chunk 写完后才 flush meta (保证一致性).
    pub async fn drive_write_queue(&mut self) -> io::Result<()> {
        // 取出所有 pending keys
        let pending_keys: Vec<PageKey> = self.write_queue.pending_keys();
        if pending_keys.is_empty() {
            return Ok(());
        }

        // 先写完所有 chunk data
        for key in &pending_keys {
            if let Some(chunk_bytes) = self.write_queue.peek_chunk_pending(*key) {
                let bytes = chunk_bytes.to_vec();
                self.io
                    .write_page_chunk(&self.block_dir, *key, bytes)
                    .await?;
            }
            self.write_queue.mark_completed(*key);
        }

        // drain completed 入 chunk_list
        let completed = self.write_queue.drain_completed();
        for handle in completed {
            self.chunk_list
                .insert_from_write_queue(handle.key, handle.chunk);
        }

        // ⭐ 全部 chunk data 确认落盘后, 再 flush meta
        self.meta.flush_dirty()?;
        self.persist_pid_state();

        Ok(())
    }

    /// ⭐ 自动持久化: 周期/计数检查.
    /// 如果 writes >= 256 或 elapsed >= 10s, 触发 WAL seal.
    /// 返回 true 表示触发了 flush.
    ///
    /// ⭐ 修复 (2026-08-02, bad page type 根因): 不再将驻留 chunk 快照
    /// 入 write_queue. 原设计意图是周期刷盘保证持久性, 但:
    /// - 读路径优先命中 nowchunks, 快照对读毫无价值
    /// - 快照经 flush 管道后插入 chunk_list, 会与 swap 的完整数据
    ///   产生时序竞态 → 旧快照遮蔽新数据 → 全零页 → bad page type
    /// - 持久性由 WAL (periodic/strict) + swap (满 chunk) + 显式 flush
    ///   (shutdown) 三重保证, 无需 periodic 快照
    pub async fn maybe_periodic_flush(&mut self) -> io::Result<bool> {
        const FLUSH_WRITE_THRESHOLD: u64 = 256;
        const FLUSH_PERIOD_SECS: u64 = 10;

        let should_flush = self.write_count_since_flush >= FLUSH_WRITE_THRESHOLD
            || self.last_flush_time.elapsed().as_secs() >= FLUSH_PERIOD_SECS;

        if !should_flush {
            return Ok(false);
        }

        // 仅重置计数器 + 触发 WAL seal, 不再快照驻留 chunk
        self.write_count_since_flush = 0;
        self.last_flush_time = std::time::Instant::now();
        Ok(true)
    }
}
