use std::io;
use std::os::fd::AsRawFd;
use std::path::Path;

use crate::types::{CHUNK_SIZE, IoBackendConfig};

use super::backend::PagerIoBackend;
use super::uring_state::IoUringBackend;

#[cfg(target_os = "linux")]
impl Default for IoUringBackend {
    fn default() -> Self {
        Self::new(IoBackendConfig::default())
    }
}

#[cfg(target_os = "linux")]
impl PagerIoBackend for IoUringBackend {
    async fn read_chunk(&self, path: &Path, off: u64) -> io::Result<Vec<u8>> {
        // 尝试 fixed file + fixed buffer 路径 (T18b)
        if self.use_fixed_file && self.use_fixed_buffer {
            self.ensure_buf_pool();

            if let Some(file_slot) = self.acquire_file_slot(path) {
                // 限定 RefCell borrow 范围, 不跨 await
                let alloc_result = {
                    let mut bp = self.buf_pool.borrow_mut();
                    bp.as_mut().and_then(|pool| {
                        if pool.available() > 0 {
                            let (buf, buf_slot) = pool.alloc();
                            Some((buf.as_mut_ptr(), buf_slot, buf.len()))
                        } else {
                            None
                        }
                    })
                };

                if let Some((buf_ptr, buf_slot, _len)) = alloc_result {
                    let n = scheduler::io_ops::read_fixed_buf(
                        file_slot,
                        buf_slot,
                        buf_ptr,
                        CHUNK_SIZE as u32,
                        off,
                    )
                    .await?;

                    // 归还 buffer 后, 再从 buf_ptr 拷贝数据
                    let result = {
                        let mut bp = self.buf_pool.borrow_mut();
                        if let Some(pool) = bp.as_mut() {
                            let data = unsafe { std::slice::from_raw_parts(buf_ptr, n as usize) };
                            let vec = data.to_vec();
                            pool.recycle(buf_slot);
                            vec
                        } else {
                            vec![0u8; n as usize]
                        }
                    };

                    if n != CHUNK_SIZE {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            format!("read_fixed_buf short: {} of {}", n, CHUNK_SIZE),
                        ));
                    }
                    return Ok(result);
                }
            }
        }

        // 尝试 fixed file 路径 (T18a)
        let mut buf = self.alloc_chunk_buffer();
        if self.use_fixed_file
            && let Some(slot) = self.acquire_file_slot(path)
        {
            let n = scheduler::io_ops::read_fixed(slot, &mut buf, off).await?;
            if n != CHUNK_SIZE {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("io_uring read_fixed short: {} of {}", n, CHUNK_SIZE),
                ));
            }
            return Ok(buf);
        }

        // fallback: 普通 fd (O_DIRECT 时会自动添加)
        let f = self.open_file(path, false)?;
        let fd = f.as_raw_fd();
        let n = scheduler::io_ops::read(fd, &mut buf, off).await?;
        drop(f);
        if n != CHUNK_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("io_uring read short: {} of {}", n, CHUNK_SIZE),
            ));
        }

        Ok(buf)
    }

    async fn read_page(&self, path: &Path, off: u64, len: usize) -> io::Result<Vec<u8>> {
        // The registered buffers are 1MiB and O_DIRECT requires stricter
        // alignment. Keep those configurations on the established chunk path.
        if self.o_direct {
            let chunk_off = off / CHUNK_SIZE as u64 * CHUNK_SIZE as u64;
            let page_off = (off - chunk_off) as usize;
            let chunk = self.read_chunk(path, chunk_off).await?;
            return Ok(chunk[page_off..page_off + len].to_vec());
        }
        let f = self.open_file(path, false)?;
        let mut buf = vec![0u8; len];
        let n = scheduler::io_ops::read(f.as_raw_fd(), &mut buf, off).await?;
        if n != len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("io_uring page read short: {} of {}", n, len),
            ));
        }
        Ok(buf)
    }

    async fn write_chunk(&self, path: &Path, off: u64, data: &[u8]) -> io::Result<()> {
        // 尝试 fixed file + fixed buffer 路径 (T18b)
        if self.use_fixed_file && self.use_fixed_buffer {
            self.ensure_buf_pool();

            if let Some(file_slot) = self.acquire_file_slot(path) {
                // 限定 RefCell borrow 范围 (alloc + copy), 不跨 await
                let alloc_result = {
                    let mut bp = self.buf_pool.borrow_mut();
                    bp.as_mut().and_then(|pool| {
                        if pool.available() > 0 {
                            let (buf, buf_slot) = pool.alloc();
                            buf[..data.len()].copy_from_slice(data);
                            Some((buf.as_ptr(), buf_slot, data.len()))
                        } else {
                            None
                        }
                    })
                };

                if let Some((buf_ptr, buf_slot, write_len)) = alloc_result {
                    let n = scheduler::io_ops::write_fixed_buf(
                        file_slot,
                        buf_slot,
                        buf_ptr,
                        write_len as u32,
                        off,
                    )
                    .await?;
                    scheduler::io_ops::fsync_fixed(file_slot).await?;

                    let mut bp = self.buf_pool.borrow_mut();
                    if let Some(pool) = bp.as_mut() {
                        pool.recycle(buf_slot);
                    }

                    if n != data.len() {
                        return Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            format!("write_fixed_buf short: {} of {}", n, data.len()),
                        ));
                    }
                    return Ok(());
                }
            }
        }

        // 尝试 fixed file 路径 (T18a)
        if self.use_fixed_file
            && let Some(slot) = self.acquire_file_slot(path)
        {
            // O_DIRECT 需要 buffer 512B 对齐, 对齐后拷贝
            if self.o_direct {
                let mut aligned = Self::alloc_direct_buffer();
                aligned[..data.len()].copy_from_slice(data);
                let n = scheduler::io_ops::write_fixed(slot, &aligned[..data.len()], off).await?;
                scheduler::io_ops::fsync_fixed(slot).await?;
                if n != data.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        format!(
                            "io_uring write_fixed+odirect short: {} of {}",
                            n,
                            data.len()
                        ),
                    ));
                }
            } else {
                let n = scheduler::io_ops::write_fixed(slot, data, off).await?;
                scheduler::io_ops::fsync_fixed(slot).await?;
                if n != data.len() {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        format!("io_uring write_fixed short: {} of {}", n, data.len()),
                    ));
                }
            }
            return Ok(());
        }

        // fallback: 普通 fd (O_DIRECT 时会自动添加)
        let f = self.open_file(path, true)?;
        let fd = f.as_raw_fd();
        if self.o_direct {
            let mut aligned = Self::alloc_direct_buffer();
            aligned[..data.len()].copy_from_slice(data);
            let n = scheduler::io_ops::write(fd, &aligned[..data.len()], off).await?;
            scheduler::io_ops::fsync(fd).await?;
            drop(f);
            if n != data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    format!("io_uring write+odirect short: {} of {}", n, data.len()),
                ));
            }
        } else {
            let n = scheduler::io_ops::write(fd, data, off).await?;
            scheduler::io_ops::fsync(fd).await?;
            drop(f);
            if n != data.len() {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    format!("io_uring write short: {} of {}", n, data.len()),
                ));
            }
        }

        Ok(())
    }

    async fn fsync(&self, path: &Path) -> io::Result<()> {
        // 尝试 fixed file 路径 (T18a)
        if self.use_fixed_file
            && let Some(slot) = self.acquire_file_slot(path)
        {
            return scheduler::io_ops::fsync_fixed(slot).await;
        }

        // fallback: 普通 fd (O_DIRECT 时会自动添加)
        let f = self.open_file(path, false)?;
        let fd = f.as_raw_fd();
        scheduler::io_ops::fsync(fd).await?;
        drop(f);
        Ok(())
    }

    fn name(&self) -> &'static str {
        "IoUring"
    }
}
