use std::io;
use std::path::{Path, PathBuf};

use crate::types::{CHUNK_SIZE, IoBackend, IoBackendConfig, PageKey};

use super::backend::{PagerIoBackend, StdFsBackend};
#[cfg(not(target_os = "linux"))]
use super::fallback::IoUringBackend;
#[cfg(target_os = "linux")]
use super::uring_state::IoUringBackend;

// =====================================================================
// Backend 工厂: 根据 IoBackend enum 选 backend
// =====================================================================

/// ⭐ Backend 枚举, Pager 持有, 调度时 match dispatch.
/// (每 Pager 仅一个实例, 不在热路径上拷贝 — 变体尺寸差异无影响.)
#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum PagerIo {
    StdFs(StdFsBackend),
    IoUring(IoUringBackend),
}

impl PagerIo {
    /// 工厂: 根据 `IoBackendConfig` 选 backend.
    pub fn new(config: IoBackendConfig) -> Self {
        match config.backend {
            IoBackend::StdFs => PagerIo::StdFs(StdFsBackend),
            IoBackend::IoUring => PagerIo::IoUring(IoUringBackend::new(config)),
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            PagerIo::StdFs(b) => b.name(),
            PagerIo::IoUring(b) => b.name(),
        }
    }

    pub fn is_uring(&self) -> bool {
        matches!(self, PagerIo::IoUring(_))
    }

    /// 路径 helper: caller 传 PageKey, 我们解析 .block path.
    pub fn block_path(&self, block_dir: &Path, file_id: u32) -> PathBuf {
        block_dir.join(format!("{:06}.block", file_id + 1))
    }

    /// 读 chunk by PageKey (async).
    pub async fn read_page_chunk(&self, block_dir: &Path, key: PageKey) -> io::Result<Vec<u8>> {
        let path = self.block_path(block_dir, key.file_id);
        let off = (key.chunk_idx as u64) * CHUNK_SIZE as u64;
        match self {
            PagerIo::StdFs(b) => b.read_chunk(&path, off).await,
            PagerIo::IoUring(b) => b.read_chunk(&path, off).await,
        }
    }

    /// Read one physical page by chunk key, slot index and runtime page size.
    pub async fn read_page(
        &self,
        block_dir: &Path,
        key: PageKey,
        page_idx: u16,
        page_size: usize,
    ) -> io::Result<Vec<u8>> {
        let path = self.block_path(block_dir, key.file_id);
        let off = key.chunk_idx as u64 * CHUNK_SIZE as u64 + page_idx as u64 * page_size as u64;
        match self {
            PagerIo::StdFs(b) => b.read_page(&path, off, page_size).await,
            PagerIo::IoUring(b) => b.read_page(&path, off, page_size).await,
        }
    }

    /// 写 chunk by PageKey (async). write_chunk 内部已 fsync.
    pub async fn write_page_chunk(
        &self,
        block_dir: &Path,
        key: PageKey,
        data: Vec<u8>,
    ) -> io::Result<()> {
        self.write_page_chunk_slice(block_dir, key, &data).await
    }

    /// ⭐ 异步落盘: slice 版写 chunk (caller 保持字节所有权, 供 Rc 共享场景).
    pub async fn write_page_chunk_slice(
        &self,
        block_dir: &Path,
        key: PageKey,
        data: &[u8],
    ) -> io::Result<()> {
        let path = self.block_path(block_dir, key.file_id);
        let off = (key.chunk_idx as u64) * CHUNK_SIZE as u64;
        match self {
            PagerIo::StdFs(b) => b.write_chunk(&path, off, data).await,
            PagerIo::IoUring(b) => b.write_chunk(&path, off, data).await,
        }
    }

    pub async fn fsync_block(&self, block_dir: &Path, file_id: u32) -> io::Result<()> {
        let path = self.block_path(block_dir, file_id);
        match self {
            PagerIo::StdFs(b) => b.fsync(&path).await,
            PagerIo::IoUring(b) => b.fsync(&path).await,
        }
    }

    /// ⭐ Phase C: 批量写 chunk — 同 file 的 N 个 chunk 逐个 write + 单次 fsync.
    ///
    /// items 可跨 file (按 file_id 分组, 每组一次 fsync); 单 shard 通常只有 1 个 file.
    /// fsync 次数: N → distinct-file 数.
    pub async fn write_chunks_batch(
        &self,
        block_dir: &Path,
        items: &[(PageKey, &[u8])],
    ) -> io::Result<()> {
        // 按 file_id 分组, 保持提交顺序
        let mut file_ids: Vec<u32> = Vec::new();
        for (key, _) in items {
            if !file_ids.contains(&key.file_id) {
                file_ids.push(key.file_id);
            }
        }
        for file_id in file_ids {
            let path = self.block_path(block_dir, file_id);
            let group: Vec<(u64, &[u8])> = items
                .iter()
                .filter(|(k, _)| k.file_id == file_id)
                .map(|(k, d)| ((k.chunk_idx as u64) * CHUNK_SIZE as u64, *d))
                .collect();
            match self {
                PagerIo::StdFs(b) => b.write_chunks_file_batch(&path, &group).await?,
                PagerIo::IoUring(b) => b.write_chunks_file_batch(&path, &group).await?,
            }
        }
        Ok(())
    }

    /// ⭐ Phase M2/O2: page.mate 批量写 — (字节偏移, 数据) 逐个 write +
    /// 单次 fsync. O2 后粒度是 8KB 子区 (偏移 = window×1MB + sub×8KB),
    /// 末段长度可小于 8KB (截断到水位).
    pub async fn write_mate_windows(
        &self,
        mate_path: &Path,
        items: &[(u64, &[u8])],
    ) -> io::Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let group: Vec<(u64, &[u8])> = items.iter().map(|(off, d)| (*off, *d)).collect();
        match self {
            PagerIo::StdFs(b) => b.write_chunks_file_batch(mate_path, &group).await,
            // mate 末窗非 512B 对齐, 走 plain fd 批路径 (不受 o_direct 影响)
            PagerIo::IoUring(b) => b.write_plain_file_batch(mate_path, &group).await,
        }
    }

    /// ⭐ meta log: 追加写 + fsync. **不走 fd 缓存** — 段文件会被合并删除,
    /// 缓存 fd 会指向已删除 inode (写入"进空洞") 且长期运行泄漏 fd.
    pub async fn write_log_append(&self, path: &Path, off: u64, data: &[u8]) -> io::Result<()> {
        match self {
            PagerIo::StdFs(b) => b.write_chunks_file_batch(path, &[(off, data)]).await,
            PagerIo::IoUring(b) => b.write_plain_file_once(path, off, data).await,
        }
    }

    /// ⭐ G2: 同 chunk 的 N 个 runtime-sized page 批量写 + 单次 fsync.
    ///
    /// compact 死槽填充专用: 只写 dst chunk 的死页槽位, 活页不动 —
    /// crash 半写死槽无害 (meta 未指向). Page size is taken from the first
    /// item; homogeneous-chunk invariant guarantees all items match.
    pub async fn write_pages_batch(
        &self,
        block_dir: &Path,
        key: PageKey,
        items: &[(u16, &[u8])],
    ) -> io::Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let page_size = items[0].1.len();
        let path = self.block_path(block_dir, key.file_id);
        let base = (key.chunk_idx as u64) * CHUNK_SIZE as u64;
        let group: Vec<(u64, &[u8])> = items
            .iter()
            .map(|(p, d)| (base + (*p as u64) * page_size as u64, *d))
            .collect();
        match self {
            PagerIo::StdFs(b) => b.write_chunks_file_batch(&path, &group).await,
            PagerIo::IoUring(b) => b.write_chunks_file_batch(&path, &group).await,
        }
    }

    /// ⭐ G4: 逐出 path 的全部 fd 缓存 (block 文件 unlink 前必调,
    /// 否则 fd 泄漏且后续写打到已删除的 inode 上).
    ///
    /// - fd_cache: 移除 entry (File drop 即 close)
    /// - FdPool fixed-file 槽: 表项置 -1 + close (需 scheduler 上下文;
    ///   无上下文时仅清 fd_cache, 槽由 close_all 兑底)
    pub fn evict_path(&self, path: &Path) {
        match self {
            PagerIo::StdFs(_) => {}
            PagerIo::IoUring(b) => b.evict_path(path),
        }
    }
}

impl Default for PagerIo {
    fn default() -> Self {
        PagerIo::StdFs(StdFsBackend)
    }
}
