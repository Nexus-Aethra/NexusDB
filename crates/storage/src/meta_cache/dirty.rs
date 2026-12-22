use std::io;
use std::path::PathBuf;

use crate::file_at::FileAt;
use crate::meta_log;

use super::cache::MetaCache;

use super::bits::*;
use super::types::{
    META_WINDOW_SIZE, MetaWindowItem, SLOTS_PER_WINDOW, SUB_SIZE, SUB_SLOTS, SUBRANGES_PER_WINDOW,
    ZERO_PID,
};

impl MetaCache {
    /// ⭐ 同步全量刷盘 (flush()/close 契约: 返回即持久).
    ///
    /// 逐脏子区 `write_at` (O2: 8KB 粒度) + 单次 `sync_all`.
    /// **前提**: 无 in-flight 快照 (caller 先 drain 异步 backlog);
    /// 否则协程稍后写入的旧快照会乱序覆盖这里的新数据.
    pub fn flush_dirty(&mut self) -> io::Result<()> {
        if self.log.is_some() {
            return self.flush_dirty_log();
        }
        // ⭐ 审计 P2 (2026-10-17): 前置条件从 debug_assert 升级为**运行时硬错误**.
        // 旧实现只在 debug 下断言: release 里若真有 in-flight 快照 (异步刷盘
        // 协程还握着旧快照), 这里写的"新数据"会被协程稍后写出的旧快照**乱序
        // 覆盖** → page.mate 留下陈旧映射 (指向已释放/已复用的 chunk), 重启后
        // 读到错页. 宁可让 flush 失败 (调用方可见), 也不静默损坏.
        if self.in_flight_sub.iter().any(|b| b[0] | b[1] != 0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "flush_dirty requires no in-flight meta snapshots (drain the async backlog first)",
            ));
        }
        let mut written: Vec<(usize, usize, usize)> = Vec::new();
        for (w, sub_start, sub_len) in self.dirty_runs() {
            let bytes = self.window_bytes_range(w, sub_start, sub_len);
            let offset = w as u64 * META_WINDOW_SIZE as u64 + sub_start as u64 * SUB_SIZE as u64;
            self.mate_file.write_all_at(&bytes, offset)?;
            written.push((w, sub_start, sub_len));
        }
        if !written.is_empty() {
            self.mate_file.sync_all()?;
        }
        for (w, sub_start, sub_len) in written {
            bit_range_clear(&mut self.dirty_sub[w], sub_start, sub_len);
        }
        Ok(())
    }

    // ---------------------------------------------------------------
    // ⭐ 异步刷盘支持 (Phase M3: Pager/manager 接线用)
    // ---------------------------------------------------------------

    /// 取 dirty ∧ ¬in-flight 的连续子区快照: copy 字节 (末窗截断到实际水位),
    /// 清 dirty、标 in-flight (去重: 同子区有快照在飞时跳过, 下轮再取).
    pub fn take_dirty_subrange_snapshots(&mut self) -> Vec<MetaWindowItem> {
        let mut out = Vec::new();
        for (w, sub_start, sub_len) in self.dirty_runs() {
            let bytes = self.window_bytes_range(w, sub_start, sub_len);
            bit_range_clear(&mut self.dirty_sub[w], sub_start, sub_len);
            bit_range_set(&mut self.in_flight_sub[w], sub_start, sub_len);
            out.push(MetaWindowItem {
                window: w as u32,
                sub_start: sub_start as u16,
                sub_len: sub_len as u16,
                bytes,
            });
        }
        out
    }

    /// 收割子区快照写盘结果: Ok 清 in-flight; Err 清 in-flight + 重标
    /// dirty (下轮重试, 内存 slot 是最新值, 重取快照 ⊇ 失败快照).
    pub fn complete_subrange_flush(&mut self, window: u32, sub_start: u16, sub_len: u16, ok: bool) {
        let w = window as usize;
        if w >= self.in_flight_sub.len() {
            return; // 防御: 未知 window
        }
        let (start, len) = (sub_start as usize, sub_len as usize);
        bit_range_clear(&mut self.in_flight_sub[w], start, len);
        if !ok {
            bit_range_set(&mut self.dirty_sub[w], start, len);
        }
    }

    /// 是否还有未确认落盘的 meta (dirty ∪ in-flight 非空).
    ///
    /// log 模式: pending 缓冲 + 在飞 append/merge = 未持久; 已 append 进日志
    /// 但未合并进 mate 的条目**算持久** (崩溃后重放日志可恢复).
    pub fn has_unflushed(&self) -> bool {
        if let Some(log) = &self.log {
            return !self.pending.is_empty() || log.in_flight > 0 || log.merge_in_flight;
        }
        self.dirty_sub
            .iter()
            .chain(self.in_flight_sub.iter())
            .any(|b| b[0] | b[1] != 0)
    }

    /// in-flight 快照子区总数 (Pager backlog 判空用).
    pub fn in_flight_subrange_count(&self) -> usize {
        self.in_flight_sub.iter().map(bit_popcount).sum()
    }

    /// log 模式的同步全量 flush (flush()/close 契约: 返回即 mate 权威):
    /// pending → 日志 (fsync) → 脏子区 → mate (fsync) → 删段.
    pub(super) fn flush_dirty_log(&mut self) -> io::Result<()> {
        if self.log_busy() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "flush_dirty requires no in-flight meta log append/merge",
            ));
        }
        // 单批上限 32K 条: 循环 drain 直到 pending 清空 (同步路径必须全量).
        while !self.pending.is_empty() {
            let Some(b) = self.take_log_batch(0) else {
                break;
            };
            let r = meta_log::append_sync(&b.path, b.offset, &b.bytes);
            let done = b.done_info();
            let ok = r.is_ok();
            self.complete_log_append(done, ok);
            r?;
        }
        self.sync_write_dirty_runs()?;
        if let Some(log) = self.log.as_mut() {
            let paths: Vec<PathBuf> = log.segments.iter().map(|(_, p)| p.clone()).collect();
            meta_log::delete_segments(&paths);
            log.segments.clear();
            log.unmerged_bytes = 0;
            log.cur_seq = None;
            log.cur_off = 0;
        }
        Ok(())
    }

    /// 同步把全部脏子区写进 page.mate 并 fsync; 成功后才清 dirty 位
    /// (失败保留, 下轮重试; 部分写 + 重放幂等无害).
    pub(super) fn sync_write_dirty_runs(&mut self) -> io::Result<()> {
        let runs = self.dirty_runs();
        let mut written: Vec<(usize, usize, usize)> = Vec::with_capacity(runs.len());
        for (w, sub_start, sub_len) in runs {
            let bytes = self.window_bytes_range(w, sub_start, sub_len);
            let offset = w as u64 * META_WINDOW_SIZE as u64 + sub_start as u64 * SUB_SIZE as u64;
            self.mate_file.write_all_at(&bytes, offset)?;
            written.push((w, sub_start, sub_len));
        }
        if !written.is_empty() {
            self.mate_file.sync_all()?;
        }
        for (w, s, l) in written {
            bit_range_clear(&mut self.dirty_sub[w], s, l);
        }
        Ok(())
    }

    /// 连续脏子区段扫描: (window, sub_start, sub_len), dirty ∧ ¬in-flight,
    /// 升序 (flush_dirty / take 共用判据).
    pub(super) fn dirty_runs(&self) -> Vec<(usize, usize, usize)> {
        let mut runs = Vec::new();
        for w in 0..self.dirty_sub.len() {
            let mut i = 0usize;
            while i < SUBRANGES_PER_WINDOW {
                if !bit_get(&self.dirty_sub[w], i) || bit_get(&self.in_flight_sub[w], i) {
                    i += 1;
                    continue;
                }
                let start = i;
                while i < SUBRANGES_PER_WINDOW
                    && bit_get(&self.dirty_sub[w], i)
                    && !bit_get(&self.in_flight_sub[w], i)
                {
                    i += 1;
                }
                runs.push((w, start, i - start));
            }
        }
        runs
    }

    /// 懒扩容 slots 到至少 n 个, 并同步 window 标记数组.
    pub(super) fn ensure_capacity(&mut self, n: usize) {
        if n > self.slots.len() {
            self.slots.resize(n, ZERO_PID);
        }
        let windows = self.slots.len().div_ceil(SLOTS_PER_WINDOW);
        if windows > self.dirty_sub.len() {
            self.dirty_sub.resize(windows, [0u64; 2]);
            self.in_flight_sub.resize(windows, [0u64; 2]);
        }
        let words = self.slots.len().div_ceil(64);
        if words > self.pending_bits.len() {
            self.pending_bits.resize(words, 0);
        }
    }

    /// 序列化第 w 个 window 内 [sub_start, sub_start+sub_len) 子区的字节
    /// (末窗截断到 slots 实际水位).
    ///
    /// ⭐ O1: LE 目标上整段 memcpy — `PidLocation` 是 `repr(C, packed)` 8B 无
    /// padding, `to_bytes()` = 逐字段 `to_le_bytes` 拼接, 故 LE 内存布局即磁盘
    /// 字节序; 128K 槽的逐槽 append 循环 (~3.3ms/窗) 退化为一次 memcpy.
    /// BE 目标保留标量回退, 交叉验证由
    /// `window_snapshot_is_memcpy_fast_and_byte_exact` 钉死.
    pub(super) fn window_bytes_range(&self, w: usize, sub_start: usize, sub_len: usize) -> Vec<u8> {
        let start = w * SLOTS_PER_WINDOW + sub_start * SUB_SLOTS;
        let end = (start + sub_len * SUB_SLOTS).min(self.slots.len());
        if end <= start {
            return Vec::new();
        }
        let mut bytes = Vec::with_capacity((end - start) * 8);
        #[cfg(target_endian = "little")]
        {
            let src = &self.slots[start..end];
            // SAFETY: src 是连续排布的 [PidLocation; N], repr(C, packed) 且
            // 大小恰 8B (编译期断言), 无填充字节; 以 u8 视图读 N*8 字节全部
            // 落在该 Vec 分配内, 无对齐/越界/未初始化读.
            bytes.extend_from_slice(unsafe {
                std::slice::from_raw_parts(src.as_ptr().cast::<u8>(), src.len() * 8)
            });
        }
        #[cfg(not(target_endian = "little"))]
        {
            for slot in &self.slots[start..end] {
                bytes.extend_from_slice(&slot.to_bytes());
            }
        }
        bytes
    }
}
