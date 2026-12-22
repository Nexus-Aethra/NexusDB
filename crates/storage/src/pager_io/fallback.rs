use std::io;
use std::path::Path;

use crate::types::IoBackendConfig;

use super::backend::{PagerIoBackend, StdFsBackend};

/// 非 Linux 构建中的兼容占位后端。配置层会拒绝选择 io_uring；该实现只让程序化
/// 构造保持安全，并委托可移植的 StdFs 路径。
#[cfg(not(target_os = "linux"))]
#[derive(Debug, Default, Clone, Copy)]
pub struct IoUringBackend(StdFsBackend);

#[cfg(not(target_os = "linux"))]
impl IoUringBackend {
    pub fn new(_config: IoBackendConfig) -> Self {
        Self(StdFsBackend)
    }

    async fn write_chunks_file_batch(&self, path: &Path, items: &[(u64, &[u8])]) -> io::Result<()> {
        self.0.write_chunks_file_batch(path, items).await
    }

    async fn write_plain_file_batch(&self, path: &Path, items: &[(u64, &[u8])]) -> io::Result<()> {
        self.0.write_chunks_file_batch(path, items).await
    }

    async fn write_plain_file_once(&self, path: &Path, off: u64, data: &[u8]) -> io::Result<()> {
        self.0.write_chunks_file_batch(path, &[(off, data)]).await
    }

    fn evict_path(&self, _path: &Path) {}
}

#[cfg(not(target_os = "linux"))]
impl PagerIoBackend for IoUringBackend {
    async fn read_chunk(&self, path: &Path, off: u64) -> io::Result<Vec<u8>> {
        self.0.read_chunk(path, off).await
    }
    async fn read_page(&self, path: &Path, off: u64, len: usize) -> io::Result<Vec<u8>> {
        self.0.read_page(path, off, len).await
    }
    async fn write_chunk(&self, path: &Path, off: u64, data: &[u8]) -> io::Result<()> {
        self.0.write_chunk(path, off, data).await
    }
    async fn fsync(&self, path: &Path) -> io::Result<()> {
        self.0.fsync(path).await
    }
    fn name(&self) -> &'static str {
        "StdFsFallback"
    }
}
