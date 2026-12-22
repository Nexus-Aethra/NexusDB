use std::path::PathBuf;

use crate::meta_log;

use super::cache::MetaCache;

use super::bits::{bit_set, bit64_clear, bit64_get, bit64_set};
use super::types::{
    META_LOG_BATCH_ENTRIES, MetaLogBatch, MetaLogDone, MetaMergeBatch, MetaMergeDone,
    SLOTS_PER_WINDOW, SUB_SLOTS,
};

impl MetaCache {
    // ---------------------------------------------------------------
    // ⭐ meta log (实验): pending 缓冲 / append / 合并
    // ---------------------------------------------------------------

    /// 是否运行在 log 模式 (热路径只追加日志, page.mate 由合并更新).
    pub fn log_enabled(&self) -> bool {
        self.log.is_some()
    }

    /// 是否有在飞 append/merge (admission 去重 + flush 前置条件).
    pub fn log_busy(&self) -> bool {
        self.log
            .as_ref()
            .is_some_and(|l| l.in_flight > 0 || l.merge_in_flight)
    }

    /// pending 缓冲中的 vpid 数 (去重后).
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// 未合并日志段总字节数 (合并阈值).
    pub fn log_unmerged_bytes(&self) -> u64 {
        self.log.as_ref().map_or(0, |l| l.unmerged_bytes)
    }

    /// 在飞日志作业数 (append 或 merge, 0/1).
    pub fn log_inflight_count(&self) -> usize {
        self.log
            .as_ref()
            .is_some_and(|l| l.in_flight > 0 || l.merge_in_flight) as usize
    }

    /// 取一批 pending → 日志记录 (按 vpid 去重后的当前值), 分配段偏移.
    ///
    /// 同时给这批 vpid 所在子区标 dirty — 供后续 `take_merge_batch` 生成
    /// mate 快照. 返回 None: 无 pending / 已有在飞作业.
    ///
    /// `promote_prefix_at_take`: 调用方在取批前的延迟释放队列长度.
    /// 只有本批**把 pending 队列全取走**时, 这些释放的映射才确定被覆盖,
    /// 回执才携带可 promote 的前缀; 否则为 0 (保守等待下一批).
    pub fn take_log_batch(&mut self, promote_prefix_at_take: usize) -> Option<MetaLogBatch> {
        {
            let log = self.log.as_ref()?;
            if log.in_flight > 0 || log.merge_in_flight || self.pending.is_empty() {
                return None;
            }
        }
        let mut entries: Vec<u64> = Vec::new();
        let mut popped = 0usize;
        while popped < META_LOG_BATCH_ENTRIES {
            let Some(vpid) = self.pending.pop_front() else {
                break;
            };
            popped += 1;
            let idx = vpid as usize;
            if !bit64_get(&self.pending_bits, idx) {
                continue;
            }
            bit64_clear(&mut self.pending_bits, idx);
            if idx < self.slots.len() {
                entries.push(vpid);
            }
        }
        if entries.is_empty() {
            return None;
        }
        let covered = self.pending.is_empty();
        let promote_prefix = if covered { promote_prefix_at_take } else { 0 };
        let mut bytes = Vec::with_capacity(
            entries.len() * meta_log::RECORD_SIZE + meta_log::HEADER_SIZE as usize,
        );
        for vpid in &entries {
            let idx = *vpid as usize;
            meta_log::encode_record(&mut bytes, *vpid, self.slots[idx]);
            let sub = (idx % SLOTS_PER_WINDOW) / SUB_SLOTS;
            bit_set(&mut self.dirty_sub[idx / SLOTS_PER_WINDOW], sub);
        }
        let log = self.log.as_mut().expect("log checked above");
        let rec_len = bytes.len() as u64;
        let (seq, new_segment, offset) = match log.cur_seq {
            Some(s) if log.cur_off + rec_len <= meta_log::SEGMENT_SIZE => (s, false, log.cur_off),
            _ => (log.next_seq, true, 0),
        };
        let path = meta_log::segment_path(&log.dir, seq);
        let prev_seq = log.cur_seq;
        let prev_off = log.cur_off;
        if new_segment {
            let mut buf = Vec::with_capacity(meta_log::HEADER_SIZE as usize + bytes.len());
            buf.extend_from_slice(&meta_log::header_bytes());
            buf.extend_from_slice(&bytes);
            bytes = buf;
            log.next_seq = seq + 1;
            log.segments.push((seq, path.clone()));
            log.cur_seq = Some(seq);
            log.cur_off = bytes.len() as u64;
            log.unmerged_bytes += bytes.len() as u64;
        } else {
            log.cur_off += rec_len;
            log.unmerged_bytes += rec_len;
        }
        log.in_flight = 1;
        let bytes_len = bytes.len() as u64;
        Some(MetaLogBatch {
            seq,
            path,
            offset,
            bytes,
            entries,
            new_segment,
            prev_seq,
            prev_off,
            bytes_len,
            promote_prefix,
        })
    }

    /// 收割 append 结果. 失败: 回滚段位置/截断半写段 + 条目重排队.
    /// 返回 pending 是否已空 (供 "meta 全部持久" 判定).
    pub fn complete_log_append(&mut self, done: MetaLogDone, ok: bool) -> bool {
        {
            let Some(log) = self.log.as_mut() else {
                return false;
            };
            log.in_flight = 0;
            if !ok {
                log.cur_seq = done.prev_seq;
                log.cur_off = done.prev_off;
                log.unmerged_bytes = log.unmerged_bytes.saturating_sub(done.bytes_len);
                if done.new_segment {
                    log.segments.retain(|(s, _)| *s != done.seq);
                    let _ = std::fs::remove_file(&done.path);
                    // 注意: seq 不回退 — 路径绝不复用, 避免 PagerIo fd 缓存
                    // 持有已删除 inode 的 fd 导致后续写入"写进空洞".
                } else {
                    // 半写尾部必须截断: 否则下次追加后重放会把残留字节当记录.
                    let _ = meta_log::truncate_sync(&done.path, done.prev_off);
                }
            }
        }
        if !ok {
            for vpid in done.entries {
                let idx = vpid as usize;
                if !bit64_get(&self.pending_bits, idx) {
                    bit64_set(&mut self.pending_bits, idx);
                    self.pending.push_back(vpid);
                }
            }
        }
        self.pending.is_empty()
    }

    /// 取合并作业: (可选) 先把 pending 追加进日志, 再快照全部脏子区写 mate,
    /// 成功后删除全部已合并段. 返回 None: 无内容 / 已有在飞作业.
    ///
    /// **不变式**: 快照在调用线程同步完成; 此刻内存值 = "已 append 的日志前缀
    /// + 本批 pending" (本批先 append 后写 mate), 新写入不会进入本批快照.
    pub fn take_merge_batch(
        &mut self,
        mate_path: PathBuf,
        promote_prefix_at_take: usize,
    ) -> Option<MetaMergeBatch> {
        {
            let log = self.log.as_ref()?;
            if log.in_flight > 0 || log.merge_in_flight {
                return None;
            }
            if self.pending.is_empty() && self.dirty_count() == 0 {
                return None;
            }
        }
        let log_batch = self.take_log_batch(promote_prefix_at_take);
        let promote_prefix = match &log_batch {
            Some(b) => b.promote_prefix,
            // pending 本来就空: 全部映射已在日志里, 合并写 mate 后前缀可释放.
            None => promote_prefix_at_take,
        };
        if self.dirty_count() == 0 {
            // 防御: 没有可合并内容 — 已取的批退回 pending (按失败回滚).
            if let Some(b) = log_batch {
                let done = b.done_info();
                self.complete_log_append(done, false);
            }
            return None;
        }
        let items = self.take_dirty_subrange_snapshots();
        if items.is_empty() {
            if let Some(b) = log_batch {
                let done = b.done_info();
                self.complete_log_append(done, false);
            }
            return None;
        }
        let segments: Vec<PathBuf> = self
            .log
            .as_ref()?
            .segments
            .iter()
            .map(|(_, p)| p.clone())
            .collect();
        if let Some(l) = self.log.as_mut() {
            l.merge_in_flight = true;
        }
        Some(MetaMergeBatch {
            log: log_batch,
            items,
            segments,
            mate_path,
            promote_prefix,
        })
    }

    /// 收割合并结果. 成功 (log+mate 均 ok): 删段 + 重置日志; 失败保留段待重试.
    pub fn complete_merge(&mut self, done: MetaMergeDone, log_ok: bool, mate_ok: bool) {
        if let Some(ld) = done.log {
            self.complete_log_append(ld, log_ok);
        }
        for (w, s, l) in done.items {
            self.complete_subrange_flush(w, s, l, mate_ok);
        }
        if let Some(log) = self.log.as_mut() {
            log.merge_in_flight = false;
            if mate_ok && log_ok {
                meta_log::delete_segments(&done.segments);
                log.segments.clear();
                log.unmerged_bytes = 0;
                log.cur_seq = None;
                log.cur_off = 0;
            }
        }
    }
}
