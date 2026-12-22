use std::fs::OpenOptions;
use std::io;
use std::path::Path;

use crate::file_at::FileAt;
use crate::meta_cache::MetaCache;
use crate::types::{DEFAULT_DB_ID, offset_to_pid_sized, pid_to_offset};

use super::writer::ChunkWriter;

impl ChunkWriter {
    /// ⭐ flush pending chunk 到 .block 文件 + 更新 MetaCache.
    ///
    /// 简化 (TDD 第一版):
    /// 1. 把 current (Vec<u8>) pwrite 到 disk offset = `pid_to_offset(first_pid)`
    /// 2. 遍历 pending_entries, 调 `meta.write(vpid, pid)` 更新 vpid→pid 映射
    /// 3. 清 current + pending
    ///
    /// 注意: 实际生产应替换为 scheduler::io_ops::write + fsync (T11 polish).
    pub fn flush(&mut self, meta: &mut MetaCache) -> io::Result<()> {
        if self.pending_entries.is_empty() {
            return Ok(());
        }

        // 1. 打开 .block fd (T12.10: per-(db, file_id) 路径)
        let (cur_db, cur_file_id, cur_chunk_idx) = self.current_key;
        let block_path = self
            .block_paths
            .get(&(cur_db, cur_file_id))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "no block_path registered for db={} file_id={}",
                        cur_db, cur_file_id
                    ),
                )
            })?;
        let f = OpenOptions::new().write(true).open(block_path)?;
        // 计算 disk offset: 用 runtime page size/flags 构造首 pid, 再反算 chunk 起始.
        let first_page_idx = self.pending_entries[0].1;
        let first_pid = offset_to_pid_sized(
            cur_file_id,
            cur_chunk_idx,
            first_page_idx,
            self.current_page_size,
        );
        let chunk_start_offset =
            pid_to_offset(&first_pid) - (first_page_idx as u64) * self.current_page_size as u64;

        // 2. pwrite current bytes 到 disk. 只写已填充的 runtime-sized pages.
        let write_len = self.current.len();
        if write_len == 0 {
            // 罕见: pending_entries 非空但 current 空 → caller 错误
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "pending chunk has no bytes to flush",
            ));
        }
        if !write_len.is_multiple_of(self.current_page_size) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "pending chunk length {write_len} is not aligned to page size {}",
                    self.current_page_size
                ),
            ));
        }
        // 只写已填充的部分 (不写零字节)
        let buf = &self.current[..write_len];
        f.write_all_at(buf, chunk_start_offset)?;
        f.sync_all()?;

        // 3. 更新 MetaCache: 每个 pending entry 写一个 PidLocation
        for (vpid, page_idx_in_chunk) in &self.pending_entries {
            let pid = offset_to_pid_sized(
                cur_file_id,
                cur_chunk_idx,
                *page_idx_in_chunk,
                self.current_page_size,
            );
            meta.write(*vpid, pid);
        }

        // 4. 清 pending, 准备下一 chunk
        self.current.clear();
        self.pending_entries.clear();
        self.next_page_in_chunk = 0;

        Ok(())
    }

    pub fn pending_count(&self) -> usize {
        self.pending_entries.len()
    }

    pub fn current_chunk_idx(&self) -> u8 {
        self.current_key.2
    }

    pub fn next_page_in_chunk(&self) -> usize {
        self.next_page_in_chunk
    }

    /// 当前 pending chunk 的 runtime page size.
    pub fn current_page_size(&self) -> usize {
        self.current_page_size
    }

    /// 当前 pending chunk 的 page 槽位数.
    pub fn current_capacity(&self) -> usize {
        self.current_capacity
    }

    /// ⭐ T12.10: 返回默认 db=0 的 .block 文件父目录.
    /// 兼容旧 API: 假定 Pager 在单 db 模式下用此.
    /// 多 db 模式 caller 应自己持有路径, 不用此方法.
    pub fn block_dir(&self) -> &Path {
        self.block_paths
            .get(&(DEFAULT_DB_ID, 0))
            .and_then(|p| p.parent())
            .unwrap_or(Path::new("."))
    }
}
