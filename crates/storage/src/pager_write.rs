//! Pager 批量写批 (拆自 pager.rs).
//!
//! `PageWriteBatch`: 一次提交多 page 到 nowchunks, 返回 vpid→pid mappings.
//! `submit` 内完成 pid 分配 (复用/COW)、chunk 驻留兜底、meta_cache 写回与自动换盘.

use std::io;

use crate::meta_page::{META_PID, META_VPID};
use crate::page_pool;
use crate::pager::{Pager, next_bump_chunk};
use crate::types::{
    CHUNK_SIZE, PAGE_SIZE, PageKey, PidLocation, is_supported_page_size, pid_page_size,
};

pub struct PageWriteBatch {
    /// 待提交 (vpid, page_data)
    pages: Vec<(u64, crate::page_pool::PageBuf)>,
}

/// PageWriteBatch 上限 16 page (256KB). 超过触发 panic (DESIGN §3.0.5).
pub const MAX_BATCH_PAGES: usize = 16;

impl PageWriteBatch {
    pub fn new() -> Self {
        Self { pages: Vec::new() }
    }

    /// 加一个 page 进 batch.
    pub fn add(&mut self, vpid: u64, data: impl Into<crate::page_pool::PageBuf>) -> &mut Self {
        assert!(
            self.pages.len() < MAX_BATCH_PAGES,
            "PageWriteBatch 超过 16 page 上限 (256KB), 应 caller 分批"
        );
        self.pages.push((vpid, data.into()));
        self
    }

    /// 当前 batch 中的 page 数.
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    /// ⭐ 提交: 把所有 page 一次性 memcpy 到 nowchunks + 分配 pid + 写回 meta_cache.
    ///
    /// **流程** (单线程连续, 不 await):
    /// 1. 遍历 pages, 调 `pid_alloc.alloc()` 拿 pid
    /// 2. chunk 满 (== 64 page) → rotate_to 下一 chunk (或新 file)
    /// 3. memcpy 到 nowchunks
    /// 4. meta_cache.write(vpid, pid) 标 dirty
    /// 5. 返回 mappings 给 caller (供 debug / 验证)
    ///
    /// **⭐ T12.14 特殊: META_VPID 走 META_PID 直接覆盖 (不 COW)**.
    /// MetaPage 设计上是固定位置 (chunk 0 page 0), 必须始终在 META_PID.
    /// 走通用 pid_alloc 会把 MetaPage COW 到一个新 page, 破坏固定位置约定
    /// (写盘后 disk page 0 仍是旧 MetaPage, 实际 MetaPage 在另一个 page).
    pub async fn submit(self, pager: &mut Pager) -> io::Result<Vec<(u64, PidLocation)>> {
        let mut mappings = Vec::with_capacity(self.pages.len());
        for (vpid, data) in self.pages {
            let page_size = data.len();
            if !is_supported_page_size(page_size) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unsupported page size in write batch: {page_size}"),
                ));
            }
            // 1. 分配 pid
            //    ⭐ META_VPID 例外: 始终用 META_PID (MetaPage 必须在固定位置)
            //
            //    ⭐⭐⭐ 关键设计: **复用 vs COW** (2026-07-26 改为直接问 nowchunks):
            //    - vpid 旧 pid 对应的 chunk **仍在 nowchunks** → **复用原 pid**
            //      原位覆盖同一 page_idx (增量写, 不浪费槽位)
            //    - 否则 (新 vpid / chunk 已 swap/flush 走) → **alloc 新 pid** 走纯 COW
            //
            //    **语义修正**: 旧代码用 meta.is_dirty(vpid) 判定, 但 swap 后 meta 仍
            //    dirty 而 chunk 已不在内存 (旧版靠 reinsert_clean 兜底)。去掉 reinsert
            //    后 dirty 不再等价"chunk 驻留", 必须直接问 nowchunks (meta 是 SoT)。
            // ⭐ P3: liveness 更新延后到页数据成功写入 nowchunks 之后 —
            // 旧实现先记旧页死/新页活, 若驻留兜底读盘失败提前返回, meta 仍
            // 指向旧页而活性已减到 0 → 仍被引用的 chunk 可能被回收复用.
            let (pid, replaced, new_page) = if vpid == META_VPID {
                if page_size != PAGE_SIZE {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("MetaPage must remain {PAGE_SIZE} bytes, got {page_size}"),
                    ));
                }
                // MetaPage 固定位置覆盖, 首写计一次活 (延后到写入成功)
                (META_PID, None, pager.meta.read(META_VPID).is_none())
            } else if let Some(old_pid) = pager.meta.read(vpid)
                && pid_page_size(&old_pid) == page_size
                && pager
                    .nowchunks
                    .peek_chunk(PageKey {
                        file_id: old_pid.file_id(),
                        chunk_idx: old_pid.chunk_idx(),
                    })
                    .is_some()
            {
                // 复用原 pid (chunk 还在内存, 原位覆盖同一 page_idx)
                (old_pid, None, false)
            } else {
                // COW: alloc 新 pid
                let old_pid_opt = pager.meta.read(vpid);
                let new_pid = loop {
                    if let Some(p) = pager.pid_alloc.alloc_for_page_size(page_size) {
                        break p;
                    }
                    // chunk 满: rotate. ⭐ G3: 优先复用 free chunk (compact
                    // 释放 + meta 已确认), 无 free 才 bump 高水位.
                    // 复用 chunk 预先插入空视图 (磁盘历史内容全死,
                    // 驻留兜底不得加载旧死页).
                    let (next_file, next_chunk) =
                        if let Some(free) = pager.liveness.pop_free_chunk() {
                            pager.nowchunks.insert_empty(free, page_size);
                            pager.on_reused_chunk = true;
                            (free.file_id, free.chunk_idx)
                        } else {
                            let t = pager.pid_bump_next;
                            pager.pid_bump_next = next_bump_chunk(t.0, t.1);
                            pager.on_reused_chunk = false;
                            t
                        };
                    pager
                        .pid_alloc
                        .rotate_to_for_page_size(page_size, next_file, next_chunk);
                };
                // 新 vpid 或覆盖旧页: 都是分配到新 pid, 需要计新页活
                (new_pid, old_pid_opt, true)
            };

            // 2. memcpy 到 nowchunks (user data 完整保留, 不构造 header)
            let key = PageKey {
                file_id: pid.file_id(),
                chunk_idx: pid.chunk_idx(),
            };
            // ⭐ 2026-10-17 (审计 P2): checked 转换 — 损坏 pid 显式报错
            let page_idx = crate::types::pid_page_idx_checked(&pid).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "corrupt pid for vpid {vpid}: page_idx {} >= PAGES_PER_CHUNK",
                        pid.page_idx()
                    ),
                )
            })?;
            // ⭐ 驻留兜底: chunk 不在 nowchunks 时加载完整视图, 避免全 0
            //    ChunkBuf 覆盖历史 page. 触发: reopen 首写 / 固定位置页 (MetaPage)
            //    所在 chunk 被 swap 后再写 / COW rotate 首写新 chunk.
            //
            //    ⭐ 加载源优先级必须与读路径一致 (最新优先):
            //    write_queue pending → completed → in_flight → chunk_list → disk.
            //    否则 swap 后立即重建会从 disk 读到 stale 视图, 而读路径
            //    nowchunks 优先 → 读到坏页 (catalog_many_dbs 回归抓到).
            if pager.nowchunks.peek_chunk(key).is_none() {
                let ck: crate::chunk_lru::ChunkKey = key.into();
                let bytes = if let Some(b) = pager.write_queue.peek_chunk_pending(key) {
                    b.to_vec()
                } else if let Some(b) = pager.write_queue.peek_chunk_completed(key) {
                    b.to_vec()
                } else if let Some(b) = pager.in_flight.get(&key) {
                    (**b).clone()
                } else if pager.chunk_list.contains(&ck) {
                    pager.chunk_list.peek(&ck).unwrap().to_vec()
                } else {
                    let disk_start = pager.path_trace_enabled().then(std::time::Instant::now);
                    match pager.io.read_page_chunk(&pager.block_dir, key).await {
                        Ok(b) => {
                            if let Some(start) = disk_start {
                                pager.trace_write_residency_disk_load(
                                    start.elapsed().as_nanos() as u64
                                );
                            }
                            b
                        }
                        // ⭐ 2026-10-17 (审计新 P1-1): 仅"块不存在/尾部未写"
                        // 可退化为全零 — 那是新 chunk 的初始内容. 其他 IO 错误
                        // (权限/硬件/...) 必须传播: 旧实现 `Err(_) => 全零` 吞掉
                        // 一切错误, 全零 chunk 随后参与 flush → **历史数据被
                        // 静默覆盖为零** (数据毁灭).
                        Err(e) if chunk_absent(&e) => vec![0u8; CHUNK_SIZE],
                        Err(e) => return Err(e),
                    }
                };
                pager.nowchunks.load_full_view(key, bytes, page_size);
            }
            pager
                .nowchunks
                .write_page_with_vpid(key, page_idx, vpid, &data);
            let chunk = pager
                .nowchunks
                .peek_chunk(key)
                .expect("page was just written into nowchunks");
            let page_off = page_idx as usize * page_size;
            // PageCache is read-admitted.  Updating only an already-hot page
            // preserves coherence without copying every cold random write.
            pager.chunk_list.refresh_page_if_present(
                key,
                page_idx,
                &chunk[page_off..page_off + page_size],
            );
            // ⭐ 热路径优化: page 字节已 memcpy 进 nowchunks, Box 归还页池
            // (闭合 page_pool 循环: read alloc → submit 消费 → recycle).
            page_pool::recycle(data);
            // ⭐ P3: 页数据已成功写入 nowchunks → 此时才更新活性 (见上方注释).
            if let Some(old) = replaced {
                pager.liveness.on_page_dead(old);
            }
            if new_page {
                pager.liveness.on_page_alloc(pid, vpid);
            }
            // 3. 写回 meta_cache (标 dirty, 持久化在 flush 时).
            pager.meta.write(vpid, pid);

            // 4. ⭐ 自动持久化: 检查 chunk 是否已满, 满则 swap 到 WriteQueue
            //    (背压超限时内部退化同步落盘)
            if pager.nowchunks.is_chunk_full(key) {
                pager.swap_full_chunk_to_write_queue(key).await?;
            }

            // 5. 收集 mapping
            mappings.push((vpid, pid));
        }

        // ⭐ 更新写计数
        pager.inc_write_count(mappings.len() as u64);

        Ok(mappings)
    }
}

impl Default for PageWriteBatch {
    fn default() -> Self {
        Self::new()
    }
}

/// 驻留兜底从磁盘加载 chunk 失败时, 判断是否为"块不存在/尾部未写".
///
/// 这两种情况全零 chunk 是正确的初始内容 (新 chunk 首写 / 文件尾部未写区域):
/// - `NotFound`: `.block` 文件不存在 (StdFs `File::open` / io_uring `open_file`
///   均产出该 kind);
/// - `UnexpectedEof`: 文件存在但比目标 chunk 偏移短 (StdFs `read_exact_at` /
///   io_uring 短读分支均产出该 kind).
///
/// ⭐ 2026-10-17 (审计新 P1-1): 其他 IO 错误 (PermissionDenied / 硬件错误 / ...)
/// **不得**退化为全零 — 见调用点注释.
pub(crate) fn chunk_absent(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;

    #[test]
    fn chunk_absent_classification() {
        // 新 chunk / 尾部未写 → 可退化全零
        assert!(chunk_absent(&io::Error::new(
            ErrorKind::NotFound,
            "no file"
        )));
        assert!(chunk_absent(&io::Error::new(
            ErrorKind::UnexpectedEof,
            "short read"
        )));
        // 真实 IO 错误 → 必须传播 (旧实现吞掉 → 全零覆盖历史数据)
        for kind in [
            ErrorKind::PermissionDenied,
            ErrorKind::Other,
            ErrorKind::TimedOut,
            ErrorKind::Interrupted,
        ] {
            assert!(
                !chunk_absent(&io::Error::new(kind, "io failure")),
                "{kind:?} 不得退化为全零 chunk"
            );
        }
    }
}
