use std::io;

use crate::page_pool;
use crate::types::{PageKey, pid_page_size};

use super::types::Pager;

impl Pager {
    /// 读 page. **核心四源查找** (nowchunks + WriteQueue + chunk_list + disk):
    /// 1. peek nowchunks (有 → 立即返回 owned bytes)
    /// 2. WriteQueue peek (pending 或 completed 中的 chunk 对读路径可见)
    /// 3. peek chunk_list (有 → 切片返回)
    /// 4. miss → load_fn 同步读 .block → 插入 chunk_list → 切片返回
    pub async fn read(&mut self, vpid: u64) -> io::Result<crate::page_pool::PageBuf> {
        // 1. meta_cache 拿 pid
        let pid = self.meta.read(vpid).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("vpid {} not mapped", vpid))
        })?;

        // ⭐ DIAG: 检测非 META vpid 指向 META_PID (bad page type 根因定位)
        if crate::chunk_writer::diag_enabled()
            && vpid != crate::meta_page::META_VPID
            && pid.file_id() == 0
            && pid.chunk_idx() == 0
            && pid.page_idx() == 0
        {
            eprintln!(
                "[DIAG-META-PID] vpid={vpid} maps to META_PID (0,0,0)! \
                 backtrace:\n{:?}",
                std::backtrace::Backtrace::force_capture()
            );
        }

        let page_size = pid_page_size(&pid);
        let key = PageKey {
            file_id: pid.file_id(),
            chunk_idx: pid.chunk_idx(),
        };
        // ⭐ 2026-10-17 (审计 P2): checked 转换 — 损坏 pid (越界槽号)
        // 显式报错, 不静默截断寻址错误页 / 切片越界 panic.
        let page_idx = crate::types::pid_page_idx_checked(&pid).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "corrupt pid for vpid {vpid}: page_idx {} >= slots for page_size {page_size}",
                    pid.page_idx()
                ),
            )
        })?;

        // 2. nowchunks 优先 (有最新未 flush 数据)
        if let Some(chunk_bytes) = self.nowchunks.peek_chunk(key) {
            if self.path_trace_enabled {
                self.path_trace.nowchunk_hits += 1;
            }
            let mut out = page_pool::alloc_sized(page_size);
            let off = page_idx as usize * page_size;
            out.copy_from_slice(&chunk_bytes[off..off + page_size]);
            // ⭐ DIAG: 检测从 nowchunks 读到坏页 (bad page type 根因)
            if crate::chunk_writer::diag_enabled()
                && vpid != crate::meta_page::META_VPID
                && (out[0..4] != [0x4C, 0x43, 0x42, 0x50] || (out[4] != 2 && out[4] != 3))
            {
                eprintln!(
                    "[DIAG-BADPAGE-NOWCHUNKS] vpid={vpid} pid=({},{},{}) \
                     magic={:02X?} page_type={} hdr_vpid={} key={key:?} \
                     chunk_page_count={}",
                    pid.file_id(),
                    pid.chunk_idx(),
                    pid.page_idx(),
                    &out[0..4],
                    out[4],
                    u64::from_le_bytes(out[0x18..0x20].try_into().unwrap_or_default()),
                    self.nowchunks.chunk_page_count(key)
                );
            }
            return Ok(out);
        }
        // 3. WriteQueue 检索: pending 或 completed 中的 chunk 对读路径可见
        if let Some(chunk_bytes) = self.write_queue.peek_chunk_pending(key) {
            if self.path_trace_enabled {
                self.path_trace.write_queue_hits += 1;
            }
            let mut out = page_pool::alloc_sized(page_size);
            let off = page_idx as usize * page_size;
            out.copy_from_slice(&chunk_bytes[off..off + page_size]);
            return Ok(out);
        }
        if let Some(chunk_bytes) = self.write_queue.peek_chunk_completed(key) {
            if self.path_trace_enabled {
                self.path_trace.write_queue_hits += 1;
            }
            let mut out = page_pool::alloc_sized(page_size);
            let off = page_idx as usize * page_size;
            out.copy_from_slice(&chunk_bytes[off..off + page_size]);
            return Ok(out);
        }
        // 3b. ⭐ 异步落盘: 写盘中的 in-flight 快照对读可见
        if let Some(bytes) = self.in_flight.get(&key) {
            if self.path_trace_enabled {
                self.path_trace.write_queue_hits += 1;
            }
            let mut out = page_pool::alloc_sized(page_size);
            let off = page_idx as usize * page_size;
            out.copy_from_slice(&bytes[off..off + page_size]);
            return Ok(out);
        }
        // Clean page cache deliberately comes after every newer write source.
        // A cache entry can never mask nowchunks/write_queue/in-flight data.
        if let Some(cached) = self.chunk_list.peek_page(key, page_idx, page_size) {
            let mut out = page_pool::alloc_sized(page_size);
            out.copy_from_slice(cached);
            return Ok(out);
        }
        // 4. chunk_list 命中 (peek 走 LRU 访问)
        let chunk_arc = if self.chunk_list.contains(&key.into()) {
            if self.path_trace_enabled {
                self.path_trace.lru_hits += 1;
            }
            // hit: peek 把 key 移到 front
            self.chunk_list
                .peek(&key.into())
                .expect("just checked contains")
        } else {
            if self.path_trace_enabled {
                self.path_trace.disk_misses += 1;
            }
            // miss: 同步读盘
            // ⭐ DIAG: 从磁盘读页 (最后手段) — 对最近写入的页是异常的
            if crate::chunk_writer::diag_enabled() {
                eprintln!(
                    "[DIAG-DISK-READ] vpid={vpid} key={key:?} page_idx={page_idx} \
                     — page not in nowchunks/write_queue/in_flight/chunk_list, reading from disk"
                );
            }
            let disk_start = self.path_trace_enabled.then(std::time::Instant::now);
            let bytes = self
                .io
                .read_page(&self.block_dir, key, page_idx, page_size)
                .await?;
            if let Some(start) = disk_start {
                self.path_trace.disk_read_ns += start.elapsed().as_nanos() as u64;
            }
            // ⭐ 审计 P2 (2026-10-17): 页校验和 — 磁盘→内存边界上验证.
            // 只在这一条路径上校验: nowchunks/write_queue/in_flight/LRU 的字节
            // 都源自同一份已校验的写入, 内存里不会自发损坏; 成本 = 每页一次
            // 16KB 哈希 (亚微秒级), 只在 cache miss (真正读盘) 时付.
            page::page_validate_checksum(&bytes).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("vpid {vpid} page checksum mismatch (corrupt on disk): {e}"),
                )
            })?;
            self.chunk_list.admit_page(key, page_idx, &bytes);
            self.chunk_list.note_page_miss(key, page_idx);
            let mut out = page_pool::alloc_sized(page_size);
            out.copy_from_slice(&bytes);
            return Ok(out);
        };

        // 5. 切片: chunk 内 page_idx 偏移
        let mut out = page_pool::alloc_sized(page_size);
        let off = page_idx as usize * page_size;
        out.copy_from_slice(&chunk_arc[off..off + page_size]);
        Ok(out)
    }

    /// ⭐ B 级优化: 借用版 read, caller 提供 buffer, 减少 Box 分配.
    ///
    /// `buf` length must match the page size carried by the vpid's pid.
    pub async fn read_into(&mut self, vpid: u64, buf: &mut [u8]) -> io::Result<()> {
        let pid = self.meta.read(vpid).ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("vpid {} not mapped", vpid))
        })?;
        let page_size = pid_page_size(&pid);
        if buf.len() != page_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("buf len {} != page_size {}", buf.len(), page_size),
            ));
        }

        let key = PageKey {
            file_id: pid.file_id(),
            chunk_idx: pid.chunk_idx(),
        };
        // ⭐ 2026-10-17 (审计 P2): checked 转换 (同上)
        let page_idx = crate::types::pid_page_idx_checked(&pid).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "corrupt pid for vpid {vpid}: page_idx {} >= slots for page_size {page_size}",
                    pid.page_idx()
                ),
            )
        })?;
        let off = page_idx as usize * page_size;

        if let Some(chunk_bytes) = self.nowchunks.peek_chunk(key) {
            buf.copy_from_slice(&chunk_bytes[off..off + page_size]);
            return Ok(());
        }

        // WriteQueue 检索 (pending 或 completed)
        if let Some(chunk_bytes) = self.write_queue.peek_chunk_pending(key) {
            buf.copy_from_slice(&chunk_bytes[off..off + page_size]);
            return Ok(());
        }
        if let Some(chunk_bytes) = self.write_queue.peek_chunk_completed(key) {
            buf.copy_from_slice(&chunk_bytes[off..off + page_size]);
            return Ok(());
        }
        // ⭐ 异步落盘: in-flight 快照对读可见
        if let Some(bytes) = self.in_flight.get(&key) {
            buf.copy_from_slice(&bytes[off..off + page_size]);
            return Ok(());
        }

        if let Some(cached) = self.chunk_list.peek_page(key, page_idx, page_size) {
            buf.copy_from_slice(cached);
            return Ok(());
        }

        let chunk_arc = if self.chunk_list.contains(&key.into()) {
            self.chunk_list
                .peek(&key.into())
                .expect("just checked contains")
        } else {
            let bytes = self
                .io
                .read_page(&self.block_dir, key, page_idx, page_size)
                .await?;
            self.chunk_list.admit_page(key, page_idx, &bytes);
            self.chunk_list.note_page_miss(key, page_idx);
            buf.copy_from_slice(&bytes);
            return Ok(());
        };

        buf.copy_from_slice(&chunk_arc[off..off + page_size]);
        Ok(())
    }

    /// ⭐ 拿 page 的 owned 副本 (COW). 修改返回的 bytes 不影响 chunk_list 旧值.
    ///
    /// 内部: read 已经返回 Box, 直接转发.
    pub async fn take_page_for_write(
        &mut self,
        vpid: u64,
    ) -> io::Result<crate::page_pool::PageBuf> {
        self.read(vpid).await
    }
}
