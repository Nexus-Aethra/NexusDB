use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;

use crate::file_at::FileAt;
use crate::types::CHUNK_SIZE;

/// ⭐ Pager 异步 IO 抽象 (T17).
///
/// 三方法对应 Pager 的 3 个 IO 点:
/// 1. `read_chunk(path, off)` — 1MB 读
/// 2. `write_chunk(path, off, data)` — 1MB 写 + fsync
/// 3. `fsync(path)` — 单文件 fsync
///
/// 全部 async fn, 在 Scheduler 协程上下文中调用.
///
/// **T17 注**: 内部使用, trait 不会跨 crate 边界公开, 不需要 `Send` bound.
#[allow(async_fn_in_trait)]
pub trait PagerIoBackend: std::fmt::Debug {
    /// 读 1MB chunk 从 `path[off..off+CHUNK_SIZE]`. 返回填充的 vec.
    async fn read_chunk(&self, path: &Path, off: u64) -> io::Result<Vec<u8>>;

    /// Read one runtime-sized page. Point reads avoid allocating/copying a
    /// whole 1MiB chunk on a clean-cache miss.
    async fn read_page(&self, path: &Path, off: u64, len: usize) -> io::Result<Vec<u8>>;

    /// 写 1MB chunk 到 `path[off..off+data.len()]`.
    async fn write_chunk(&self, path: &Path, off: u64, data: &[u8]) -> io::Result<()>;

    /// fsync `path`.
    async fn fsync(&self, path: &Path) -> io::Result<()>;

    /// 后端类型标签, 调试用.
    fn name(&self) -> &'static str;
}

// =====================================================================
// StdFs 实现 (同步 IO 包 async, 单 poll 完成)
// =====================================================================

/// 用 `std::fs::File` + `FileExt::read_exact_at` / `write_all_at` / `sync_all` 同步 IO.
#[derive(Debug, Default, Clone, Copy)]
pub struct StdFsBackend;

impl PagerIoBackend for StdFsBackend {
    async fn read_chunk(&self, path: &Path, off: u64) -> io::Result<Vec<u8>> {
        let f = File::open(path)?;
        let mut buf = vec![0u8; CHUNK_SIZE];
        f.read_exact_at(&mut buf, off)?;
        Ok(buf)
    }

    async fn read_page(&self, path: &Path, off: u64, len: usize) -> io::Result<Vec<u8>> {
        let f = File::open(path)?;
        let mut buf = vec![0u8; len];
        f.read_exact_at(&mut buf, off)?;
        Ok(buf)
    }

    async fn write_chunk(&self, path: &Path, off: u64, data: &[u8]) -> io::Result<()> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        f.write_all_at(data, off)?;
        f.sync_all()?;
        Ok(())
    }

    async fn fsync(&self, path: &Path) -> io::Result<()> {
        let f = File::open(path)?;
        f.sync_all()
    }

    fn name(&self) -> &'static str {
        "StdFs"
    }
}

impl StdFsBackend {
    /// ⭐ Phase C: 同文件 N 个 chunk 批量写 + 单次 fsync.
    pub(super) async fn write_chunks_file_batch(
        &self,
        path: &Path,
        items: &[(u64, &[u8])],
    ) -> io::Result<()> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        for (off, data) in items {
            f.write_all_at(data, *off)?;
        }
        f.sync_all()?;
        Ok(())
    }
}
