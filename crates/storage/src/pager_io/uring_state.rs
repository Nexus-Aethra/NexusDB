use std::cell::RefCell;
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::fd::{AsRawFd, RawFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use crate::page_pool::RegisteredBufPool;
use crate::types::{CHUNK_SIZE, IoBackendConfig};

#[derive(Debug)]
pub struct IoUringBackend {
    /// Per-Pager FD 池 (T18a). RefCell 提供内部可变性, 因为 `PagerIoBackend` 方法取 `&self`.
    pub(super) fd_pool: RefCell<scheduler::FdPool>,
    /// T18a: 是否启用 `IOSQE_FIXED_FILE` 优化.
    pub(super) use_fixed_file: bool,
    /// T18b: 注册缓冲区池 (懒注册, 首次 IO 时初始化).
    pub(super) buf_pool: RefCell<Option<RegisteredBufPool>>,
    /// T18b: 是否启用 `ReadFixed`/`WriteFixed` 固定缓冲区优化.
    pub(super) use_fixed_buffer: bool,
    /// T18d: 是否启用 O_DIRECT (绕开 page cache).
    pub(super) o_direct: bool,
    /// ⭐ Phase C: fd cache (path → File). 消除每 chunk 一次 open+close.
    pub(super) fd_cache: RefCell<HashMap<PathBuf, File>>,
}

#[cfg(target_os = "linux")]
impl IoUringBackend {
    pub fn new(config: IoBackendConfig) -> Self {
        Self {
            fd_pool: RefCell::new(scheduler::FdPool::new()),
            use_fixed_file: config.use_fixed_file,
            buf_pool: RefCell::new(None),
            use_fixed_buffer: config.use_fixed_buffer,
            o_direct: config.o_direct,
            fd_cache: RefCell::new(HashMap::new()),
        }
    }

    /// 分配 O_DIRECT 兼容的 1MB buffer (512B 对齐).
    pub(super) fn alloc_direct_buffer() -> Vec<u8> {
        use std::alloc::{Layout, alloc};
        let layout = Layout::from_size_align(CHUNK_SIZE, 512).expect("CHUNK_SIZE % 512 == 0");
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        unsafe { Vec::from_raw_parts(ptr, CHUNK_SIZE, CHUNK_SIZE) }
    }

    /// 分配 1MB buffer, o_direct 时对齐到 512B.
    pub(super) fn alloc_chunk_buffer(&self) -> Vec<u8> {
        if self.o_direct {
            Self::alloc_direct_buffer()
        } else {
            vec![0u8; CHUNK_SIZE]
        }
    }

    /// 打开文件, o_direct 时添加 O_DIRECT flag.
    pub(super) fn open_file(&self, path: &Path, write: bool) -> io::Result<std::fs::File> {
        let mut opts = std::fs::OpenOptions::new();
        opts.read(true);
        if write {
            opts.write(true).create(true).truncate(false);
        }
        if self.o_direct {
            opts.custom_flags(libc::O_DIRECT);
        }
        opts.open(path)
    }

    /// ⭐ Phase C: fd cache — 同路径复用 fd, 消除每 chunk 一次 open+close
    /// (~70-250μs 阻塞 syscall, 不走 io_uring). File 由 cache 持有,
    /// backend drop 时统一 close. 单 shard 文件数极少 (通常 1-2 个).
    pub(super) fn cached_raw_fd(&self, path: &Path, write: bool) -> io::Result<RawFd> {
        if let Some(f) = self.fd_cache.borrow().get(path) {
            return Ok(f.as_raw_fd());
        }
        let f = self.open_file(path, write)?;
        let fd = f.as_raw_fd();
        self.fd_cache.borrow_mut().insert(path.to_path_buf(), f);
        Ok(fd)
    }

    /// ⭐ Phase M2: plain fd cache (不加 O_DIRECT). page.mate window 长度
    /// 非 512B 对齐 (末窗截断), O_DIRECT 写会 EINVAL, 必须走普通 fd.
    pub(super) fn cached_plain_raw_fd(&self, path: &Path) -> io::Result<RawFd> {
        if let Some(f) = self.fd_cache.borrow().get(path) {
            return Ok(f.as_raw_fd());
        }
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let fd = f.as_raw_fd();
        self.fd_cache.borrow_mut().insert(path.to_path_buf(), f);
        Ok(fd)
    }

    /// 获取文件 slot (通用方法, 处理 o_direct).
    pub(super) fn acquire_file_slot(&self, path: &Path) -> Option<u16> {
        scheduler::with_current(|s| {
            self.fd_pool
                .borrow_mut()
                .acquire_with_flags(s.ring_mut(), path, self.o_direct)
        })
        .and_then(|r| r.ok())
    }

    /// 懒注册缓冲区池 (在 IO 协程上下文中调用).
    pub(super) fn ensure_buf_pool(&self) {
        if !self.use_fixed_buffer {
            return;
        }
        let mut pool = self.buf_pool.borrow_mut();
        if pool.is_some() {
            return;
        }
        // 在 scheduler 上下文中注册
        scheduler::with_current(|s| {
            let registered = RegisteredBufPool::register(s.ring_mut(), 2)
                .expect("Failed to register buffer pool");
            *pool = Some(registered);
        });
    }
}
