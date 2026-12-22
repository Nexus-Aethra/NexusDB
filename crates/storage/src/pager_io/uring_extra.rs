use std::fs::OpenOptions;
use std::io;
use std::os::fd::AsRawFd;
use std::path::Path;

use super::uring_state::IoUringBackend;

#[cfg(target_os = "linux")]
impl IoUringBackend {
    /// ⭐ Phase C: 同文件 N 个 chunk 批量写 + 单次 fsync (长尾对症).
    ///
    /// - fixed file 路径: `write_fixed ×N + fsync_fixed ×1`
    /// - fallback: fd cache (免每 chunk open/close) + `io_ops::write ×N + fsync ×1`
    /// - o_direct: 每个写入拷贝到 512B 对齐 buffer, fsync 仍只一次
    ///
    /// 不走 fixed buffer 路径 (池仅 2 个 1MB buffer, 批量下无法覆盖;
    /// 收益主体在 fsync 合并, 非拷贝消除).
    pub(super) async fn write_chunks_file_batch(
        &self,
        path: &Path,
        items: &[(u64, &[u8])],
    ) -> io::Result<()> {
        // fixed file 路径 (T18a)
        if self.use_fixed_file
            && let Some(slot) = self.acquire_file_slot(path)
        {
            for (off, data) in items {
                let n = if self.o_direct {
                    let mut aligned = Self::alloc_direct_buffer();
                    aligned[..data.len()].copy_from_slice(data);
                    scheduler::io_ops::write_fixed(slot, &aligned[..data.len()], *off).await?
                } else {
                    scheduler::io_ops::write_fixed(slot, data, *off).await?
                };
                if n != data.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        format!("io_uring batch write_fixed short: {} of {}", n, data.len()),
                    ));
                }
            }
            return scheduler::io_ops::fsync_fixed(slot).await;
        }

        // fallback: fd cache + 普通 fd
        let fd = self.cached_raw_fd(path, true)?;
        for (off, data) in items {
            let n = if self.o_direct {
                let mut aligned = Self::alloc_direct_buffer();
                aligned[..data.len()].copy_from_slice(data);
                scheduler::io_ops::write(fd, &aligned[..data.len()], *off).await?
            } else {
                scheduler::io_ops::write(fd, data, *off).await?
            };
            if n != data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    format!("io_uring batch write short: {} of {}", n, data.len()),
                ));
            }
        }
        scheduler::io_ops::fsync(fd).await
    }

    /// ⭐ Phase M2: page.mate window 批量写 + 单次 fsync.
    ///
    /// 不走 fixed-file / O_DIRECT / fixed-buffer 路径: mate 末窗长度任意
    /// (非 512B 对齐), 且频率低 (backlog 排空才一批) — plain fd cache +
    /// `io_ops::write ×N + fsync ×1` 已够.
    pub(super) async fn write_plain_file_batch(
        &self,
        path: &Path,
        items: &[(u64, &[u8])],
    ) -> io::Result<()> {
        let fd = self.cached_plain_raw_fd(path)?;
        for (off, data) in items {
            let n = scheduler::io_ops::write(fd, data, *off).await?;
            if n != data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    format!("io_uring mate batch write short: {} of {}", n, data.len()),
                ));
            }
        }
        scheduler::io_ops::fsync(fd).await
    }

    /// ⭐ meta log: 一次性追加写 (open → write → fsync → close).
    /// 不进入 fd 缓存: 段文件会被合并删除, 缓存会指向已删除 inode.
    pub(super) async fn write_plain_file_once(
        &self,
        path: &Path,
        off: u64,
        data: &[u8],
    ) -> io::Result<()> {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let fd = f.as_raw_fd();
        let n = scheduler::io_ops::write(fd, data, off).await?;
        scheduler::io_ops::fsync(fd).await?;
        drop(f);
        if n != data.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!("meta log append short: {} of {}", n, data.len()),
            ));
        }
        Ok(())
    }

    pub(super) fn evict_path(&self, path: &Path) {
        self.fd_cache.borrow_mut().remove(path);
        let _ = scheduler::with_current(|s| {
            self.fd_pool.borrow_mut().release_path(s.ring_mut(), path);
        });
    }
}
