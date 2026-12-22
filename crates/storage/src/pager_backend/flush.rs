use std::io;
use std::rc::Rc;

use crate::pager::{FlushBatch, Pager, count_valid_pages};
use crate::types::PageKey;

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
