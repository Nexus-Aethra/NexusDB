use std::io;

use crate::pager_write::PageWriteBatch;
use crate::types::{PAGE_SIZE, PageKey, PidLocation};

use super::jobs::{ChunkPromotionJob, MAX_INFLIGHT_CHUNKS};
use super::types::Pager;

impl Pager {
    /// Yield one background chunk-promotion request, if repeated page misses
    /// have established locality.  Scheduling and IO completion stay outside
    /// Pager so this function never blocks a foreground task.
    pub fn take_chunk_promotion(&mut self) -> Option<ChunkPromotionJob> {
        self.chunk_list
            .take_promotion()
            .map(|key| ChunkPromotionJob {
                key,
                dir: self.block_dir.clone(),
                io: self.io.clone(),
            })
    }

    /// Publish a promotion only when no newer write source exists.  Otherwise
    /// the disk snapshot is stale and must be discarded.
    pub fn complete_chunk_promotion(&mut self, key: PageKey, result: io::Result<Vec<u8>>) {
        let has_newer = self.nowchunks.peek_chunk(key).is_some()
            || self.write_queue.peek_chunk_pending(key).is_some()
            || self.write_queue.peek_chunk_completed(key).is_some()
            || self.in_flight.contains_key(&key);
        self.chunk_list
            .complete_promotion(key, (!has_newer).then(|| result.ok()).flatten());
    }

    /// 创建新 page. 分配 vpid + 走 nowchunks (单 page 也走 batch).
    pub async fn create(&mut self, data: impl Into<crate::page_pool::PageBuf>) -> io::Result<u64> {
        let data = data.into();
        let vpid = self.vpid_alloc.alloc(&mut self.meta);
        let mut batch = self.new_write_batch();
        batch.add(vpid, data);
        let mappings = batch.submit(self).await?;
        debug_assert_eq!(mappings.len(), 1);
        debug_assert_eq!(mappings[0].0, vpid);
        Ok(vpid)
    }

    /// 覆盖已存在的 vpid. 走 nowchunks 分配新 pid (COW 友好, 旧 pid 仍留在
    /// chunk_list 直到 LRU 踢出). meta_cache 写回会标 dirty, flush 时持久化.
    ///
    /// **典型用法**:
    /// - `TableDirectory` 改 leaf page 后写回
    /// - `DbRegistry` 改 MetaPage 后写回
    /// - 用户 B+Tree 内部 page 修改后写回
    ///
    /// **vpid 必须已分配并映射到某个 pid**, 否则会因 `meta.read` 失败
    /// 而在 `PageWriteBatch::submit` 内部 `nowchunks.write_page_with_vpid`
    /// 静默写入到错误位置. caller 应保证 vpid 存在 (recover 后从 MetaPage
    /// 拿到的 root_vpid 都已映射).
    pub async fn write_page(
        &mut self,
        vpid: u64,
        data: impl Into<crate::page_pool::PageBuf>,
    ) -> io::Result<()> {
        let data = data.into();
        // 验证 vpid 已映射 (防御性)
        if self.meta.read(vpid).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("write_page: vpid {} not mapped", vpid),
            ));
        }
        let mut batch = self.new_write_batch();
        batch.add(vpid, data);
        let mappings = batch.submit(self).await?;
        debug_assert_eq!(mappings.len(), 1);
        debug_assert_eq!(mappings[0].0, vpid);
        Ok(())
    }

    /// 创建一个新的 PageWriteBatch (caller 多次 add 后调 submit 一次).
    pub fn new_write_batch(&self) -> PageWriteBatch {
        PageWriteBatch::new()
    }

    /// ⭐ flush: 把 nowchunks dirty chunks 同步落盘 + 插入 chunk_list + flush meta.
    ///
    /// 流程 (DESIGN §3.0.3):
    /// 1. 遍历 nowchunks 所有 dirty chunks, 对每个:
    ///    a. pwrite chunk bytes 到 .block 对应 chunk offset
    ///    b. fsync .block
    ///    c. chunk_list.insert_from_write_queue (Arc 共享, 零拷贝)
    /// 2. flush meta_cache dirty windows → fsync page.mate
    /// 3. nowchunks 留 dirty 状态 (下次 write_page 仍走 nowchunks, lazy alloc 覆盖)
    pub async fn flush(&mut self) -> io::Result<()> {
        // ⭐ 异步落盘契约: caller (shard 主循环/close) 必须先排空 in-flight
        // 再调 flush, 否则同 key 新旧快照可能并发写同一磁盘 offset.
        // 用硬错误而非 `debug_assert`: 违反时是**并发写同一 offset**, release 下
        // 不 panic 而是把磁盘写坏 —— 必须在 release 也显式失败.
        if !self.in_flight.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "flush() requires in-flight chunks drained first (pending={} chunk(s))",
                    self.in_flight.len()
                ),
            ));
        }
        // ⭐ 纯 COW (2026-07-26): 驻留即待刷, take 即移出不回插.
        // flush 后这些 chunk 内 vpid 的后续更新走 COW alloc 新 pid.
        let resident: Vec<PageKey> = self.nowchunks.resident_keys();

        for key in resident {
            // 1. 从 nowchunks take_chunk_box 拿完整 1MB chunk.
            //    **直接写盘, 不需要 merge**: pid_alloc 单调不重用,
            //    chunk 内 page_idx 0..N 是该 chunk 内已 alloc 过的所有 page.
            //    未 alloc 过的 page_idx 位置是 0 (recover 时 magic 检查自动跳过).
            let chunk_box = match self.nowchunks.take_chunk_box(key) {
                Some(b) => b,
                None => continue,
            };

            // 2. 直接 pwrite 1MB chunk 到 .block (1MB write + fsync).
            //    chunk_box 含完整 chunk 视图 (含历史 page + 本次新写 page).
            self.io
                .write_page_chunk(&self.block_dir, key, chunk_box.to_vec())
                .await?;
            // 3. 移入 chunk_list (作为该 chunk 的最新视图, 后续 read 优先命中).
            self.chunk_list
                .insert_from_write_queue(key, chunk_box.to_vec());
            // 4. ⭐ 回滚防护: 移除 write_queue 中同 key 的 stale 快照
            //    (本次写盘版本 ⊇ 旧快照, 不清除会被旧快照回滚覆盖).
            self.write_queue.remove_pending(key);
        }

        // ⭐ 纯 COW 补充 (2026-07-26): swap 进 pending 但尚未被异步协程写盘的
        // chunk 也必须在这里落盘 —— flush() 语义是"全量持久化".
        // (旧版靠 reinsert 后驻留 chunk 全量重写掩盖了 pending 未写的问题;
        //  无 shard 主循环 drive 的纯 Pager 使用者 (测试/嵌入) 依赖此保证.)
        let pending: Vec<PageKey> = self.write_queue.pending_keys();
        for key in pending {
            if let Some(bytes) = self.write_queue.take_pending(key) {
                self.io
                    .write_page_chunk_slice(&self.block_dir, key, &bytes)
                    .await?;
                self.chunk_list.insert_from_write_queue(key, bytes);
            }
        }

        // 5. ⭐ chunk data 全部确认写完之后, 才 flush meta
        // 保证: meta 永远不会指向还没写完的 chunk data
        self.meta.flush_dirty()?;
        // ⭐ 同步 flush 后 meta 已全部持久 (原地: mate 全量写; log: 段已删) →
        // 延迟释放可立即 promote, 全空 block 立刻回收.
        self.liveness.promote_pending_free();
        self.maybe_drop_free_blocks();
        self.persist_pid_state();

        self.write_count_since_flush = 0;
        self.last_flush_time = std::time::Instant::now();

        Ok(())
    }

    /// ⭐ 自动持久化: chunk 满时 swap 到 WriteQueue.
    /// ⭐ 纯 COW (2026-07-26): take 即移出, **不再 reinsert** —— swap 后该 chunk
    /// 内 vpid 的后续更新走 COW alloc 新 pid (省掉每次 swap 的 1MB 回插拷贝).
    ///
    /// ⭐ 背压: pending + in_flight 达到 `MAX_INFLIGHT_CHUNKS` 时,
    /// 本次 swap **退化为同步落盘** —— 磁盘到上限时写入自然降速到磁盘速度,
    /// 避免写时队列无限膨胀, 且无等待+收割死锁风险.
    pub async fn swap_full_chunk_to_write_queue(&mut self, key: PageKey) -> io::Result<()> {
        // ⭐ DIAG: swap 前校验 chunk(0,0) 各页数据
        if crate::chunk_writer::diag_enabled()
            && key.file_id == 0
            && key.chunk_idx == 0
            && let Some(chunk) = self.nowchunks.peek_chunk(key)
        {
            for pidx in [0usize, 1, 30, 60, 63] {
                let off = pidx * PAGE_SIZE;
                eprintln!(
                    "[DIAG-SWAP-CHECK] page_idx={pidx} magic={:02X?} type={}",
                    &chunk[off..off + 4],
                    chunk[off + 4]
                );
            }
        }
        let Some(chunk_box) = self.nowchunks.take_chunk_box(key) else {
            return Ok(());
        };
        let chunk_vec = chunk_box.to_vec();

        // ⭐ 修复 (2026-08-02, bad page type 根因): swap 后立即作废 chunk_list
        // 中同 key 的旧快照 (maybe_periodic_flush 产生的中间快照, 如 4/14/59 页).
        // 否则 swap 数据还在 flush 管道中时, 读路径会命中 chunk_list 中的
        // 旧快照 (缺少后续写入的页) → 全零页 → bad page type.
        self.chunk_list.invalidate(&key.into());

        if self.write_queue.pending_keys().len() + self.in_flight.len() >= MAX_INFLIGHT_CHUNKS {
            // 背压: 同步落盘 (不入队). 同 key 若在 in-flight 则仍入队
            // (不能并发写同 offset), 由后续 take_flush_batches 去重处理.
            if self.in_flight.contains_key(&key) {
                self.write_queue
                    .enqueue(crate::chunk_writer::WriteHandle::new(key, chunk_vec));
                return Ok(());
            }
            // ⭐ 探针 (NLOG_PROBE=1): 背压退化同步写耗时. 用 dprintln! 而非
            // 直接引用 shard_manager (避免反向依赖). shard 端 manager.rs 的
            // maybe_periodic_flush block_on_io_ns 也会捕获到这一步的等待.
            let bp_start = std::time::Instant::now();
            self.io
                .write_page_chunk_slice(&self.block_dir, key, &chunk_vec)
                .await?;
            let bp_ns = bp_start.elapsed().as_nanos() as u64;
            // ⭐ 探针: 编译期开关 (DEBUG_PAGE_PROBE), 运行时零开销.
            // 无 shard_manager 反向依赖. shard 端 manager.rs 的
            // maybe_periodic_flush block_on_io_ns 也会捕获到这一步的等待.
            if page::debug::DEBUG_PAGE && page::debug::DEBUG_PAGE_PROBE {
                eprintln!(
                    "[pager_probe] backpressure_sync_write_ns={bp_ns} key={:?}",
                    key
                );
            }
            // 旧快照作废 (本次写盘版本 ⊇ pending 旧快照)
            self.write_queue.remove_pending(key);
            self.chunk_list.insert_from_write_queue(key, chunk_vec);
            return Ok(());
        }

        self.write_queue
            .enqueue(crate::chunk_writer::WriteHandle::new(key, chunk_vec));
        Ok(())
    }

    pub fn inc_write_count(&mut self, n: u64) {
        self.write_count_since_flush += n;
    }

    /// ⭐ Phase B: 持久化 pid_alloc 水位到 `{block_dir}/pid.state` (8B PidLocation).
    ///
    /// 在每次 meta.flush_dirty() 成功后调用 (data→meta→pid.state 顺序).
    /// pid.state 是纯 hint: recover 与 .block 扫描取较大值, 落后/丢失都安全
    /// (最多浪费少量 pid 槽, COW 语义下无害). 因此**不做 fsync** ——
    /// 收割路径上每次 2-5ms 的 fsync 会直接抬高写延迟 p99 (探针实测),
    /// 交给 page cache 回写即可. 8B 小写用同步 std fs (不值得走 io_uring).
    pub(crate) fn persist_pid_state(&self) {
        use std::io::Write;
        // ⭐ G3: 复用 chunk 上写入时 current 低于 bump 高水位, pid.state 必须写
        // bump 水位 (重启后从未分配区起分配, 复用机会由 liveness 重建恢复);
        // bump 区写入时 current 即精确水位.
        let (file_id, chunk_idx, page_idx) = if self.on_reused_chunk {
            (self.pid_bump_next.0, self.pid_bump_next.1, 0u8)
        } else {
            self.pid_alloc.current()
        };
        let pid = PidLocation {
            file_id,
            chunk_idx,
            page_idx: page_idx as u16,
            flags: crate::types::PID_ALIVE,
        };
        let path = self.block_dir.join("pid.state");
        // 失败只记日志不阻断 (退化为扫描 recover)
        let r = std::fs::File::create(&path).and_then(|mut f| f.write_all(&pid.to_bytes()));
        if let Err(e) = r {
            eprintln!("[pager] persist pid.state failed (fallback to scan recover): {e}");
        }
    }

    /// 内部: 从 .block 文件读 1MB chunk (load_fn 用).
    /// **重要**: disk page layout = [header(32B)][user_data(16352B)],
    /// chunk_list 统一存 user_data 视图 (16KB per page, 无 header).
    /// 读盘后**剥 header**: 对每个 page, 跳过前 32B, 拷贝后 16352B 进 user view.
    /// 但 PAGE_SIZE = 16KB, 而 user_data = 16352B, 这里简化:
    /// **TDD 简化**: disk page 与内存 page 都用 16KB, 落盘时写 header 到 page[0..32]
    /// (覆盖 caller 写的前 32B); 读盘后 caller 拿到的 page 字节 = disk 字节 = 含 header.
    /// caller 应知道 page header 在 page[0..32]. 后续 T8 polish 会改 page layout.
    ///
    /// **⭐ 修复 (2026-07-21)**: 与 `chunk_offset` 保持一致, 每个 .block 文件独立 offset 空间.
    ///
    /// **T16**: 走 `self.io.read_page_chunk()` 支持 StdFs / IoUring.
    async fn load_chunk_from_disk(&self, key: PageKey) -> io::Result<Vec<u8>> {
        self.io.read_page_chunk(&self.block_dir, key).await
    }
}
