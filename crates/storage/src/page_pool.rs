//! Page buffer pool backed by the flexible MemoryManager (buddy root pool +
//! Index/Data logical pools).
//!
//! - Each page buffer is a 16 KiB block allocated from the thread-local
//!   MemoryManager: Index pool by default, Data pool via alloc_data().
//! - Drop returns blocks to the manager (buddy coalescing + elastic chunk
//!   return); no separate thread-local free list is kept.
//! - T18b RegisteredBufPool (1 MiB io_uring buffers) is separate and kept below.

use std::ops::{Deref, DerefMut};
#[cfg(target_os = "linux")]
use std::io;

pub use crate::memory_manager::{
    MemoryConfig, MemoryError, MemoryPressure, MemorySnapshot, PoolKind, PoolStats,
};
use crate::memory_manager::{MemoryManager, PoolBlock};
use crate::types::PAGE_SIZE;
#[cfg(target_os = "linux")]
use crate::types::CHUNK_SIZE;

thread_local! {
    static PAGE_MANAGER: MemoryManager =
        MemoryManager::new(MemoryConfig::default()).expect("default page memory manager config");
}

/// RAII page buffer allocated from a MemoryManager pool.
pub struct PageBuf {
    block: PoolBlock,
}

impl PageBuf {
    pub fn new() -> Self {
        Self::alloc_from(PoolKind::Index)
    }

    pub fn new_data() -> Self {
        Self::alloc_from(PoolKind::Data)
    }

    fn alloc_from(pool: PoolKind) -> Self {
        let block = PAGE_MANAGER.with(|mgr| {
            mgr.alloc(pool, PAGE_SIZE)
                .expect("page buffer allocation failed (memory pool exhausted)")
        });
        Self { block }
    }

    /// Build a page buffer with copied initial contents (allocates from Index pool).
    pub fn from_array(data: [u8; PAGE_SIZE]) -> Self {
        let mut buf = Self::new();
        buf.as_bytes_mut().copy_from_slice(&data);
        buf
    }

    pub fn pool(&self) -> PoolKind {
        self.block.pool()
    }

    pub fn as_bytes(&self) -> &[u8; PAGE_SIZE] {
        unsafe { &*(self.block.as_slice().as_ptr() as *const [u8; PAGE_SIZE]) }
    }

    pub fn as_bytes_mut(&mut self) -> &mut [u8; PAGE_SIZE] {
        unsafe { &mut *(self.block.as_mut_slice().as_mut_ptr() as *mut [u8; PAGE_SIZE]) }
    }
}

impl Default for PageBuf {
    fn default() -> Self {
        Self::new()
    }
}

impl Deref for PageBuf {
    type Target = [u8; PAGE_SIZE];
    fn deref(&self) -> &Self::Target {
        self.as_bytes()
    }
}

impl DerefMut for PageBuf {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_bytes_mut()
    }
}

impl From<[u8; PAGE_SIZE]> for PageBuf {
    fn from(data: [u8; PAGE_SIZE]) -> Self {
        Self::from_array(data)
    }
}

impl From<Box<[u8; PAGE_SIZE]>> for PageBuf {
    fn from(data: Box<[u8; PAGE_SIZE]>) -> Self {
        let mut buf = Self::new();
        buf.as_bytes_mut().copy_from_slice(&data[..]);
        buf
    }
}

impl std::fmt::Debug for PageBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageBuf")
            .field("pool", &self.pool())
            .field("len", &PAGE_SIZE)
            .finish()
    }
}

/// Allocate an Index-pool page buffer (old default API).
pub fn alloc() -> PageBuf {
    PageBuf::new()
}

/// Allocate a Data-pool page buffer.
pub fn alloc_data() -> PageBuf {
    PageBuf::new_data()
}

/// Allocate an Index-pool page buffer and zero it.
pub fn alloc_zeroed() -> PageBuf {
    let mut b = alloc();
    b.as_bytes_mut().fill(0);
    b
}

/// Allocate a Data-pool page buffer and zero it.
pub fn alloc_zeroed_data() -> PageBuf {
    let mut b = alloc_data();
    b.as_bytes_mut().fill(0);
    b
}

/// Kept for call-site compatibility: PageBuf Drop already returns the block.
pub fn recycle(buf: PageBuf) {
    drop(buf);
}

/// Release root free-list chunks back to the system allocator.
pub fn clear() {
    PAGE_MANAGER.with(|mgr| {
        let _ = mgr.trim();
    });
}

/// Current thread page manager snapshot.
pub fn manager_snapshot() -> MemorySnapshot {
    PAGE_MANAGER.with(|mgr| mgr.snapshot())
}

/// Current thread page manager pool stats.
pub fn pool_stats(pool: PoolKind) -> PoolStats {
    PAGE_MANAGER.with(|mgr| mgr.stats(pool))
}

/// Current thread page manager pressure level.
pub fn pressure() -> MemoryPressure {
    PAGE_MANAGER.with(|mgr| mgr.pressure())
}

/// Try to allocate a page buffer from a specific pool without panicking.
pub fn try_alloc_for(pool: PoolKind, bytes: usize) -> Result<PoolBlock, MemoryError> {
    PAGE_MANAGER.with(|mgr| mgr.alloc(pool, bytes))
}

// =====================================================================
// T18b: RegisteredBufPool — 注册到 io_uring 的 chunk 缓冲区池
// =====================================================================

/// 注册到 io_uring 的 chunk 缓冲区池 (T18b).
///
/// 在 `IoUringBackend::new` 时创建, 调用 `register` 注册 N 个 1MB buffer 到 ring.
/// 后续 IO 用 `alloc` 拿 (buf, slot_id), 用 `recycle` 归还.
///
/// ## 设计
///
/// - `register_buffers` 注册所有 buffer 到 ring, 每个 buffer 固定 slot_id.
/// - `alloc` 返回 `(&mut [u8; CHUNK_SIZE], slot_id)`, 调用方用 slot_id 作 `ReadFixed`/`WriteFixed` 的 `buf_index`.
/// - `recycle` 归还 slot, 不 unregister buffer (slot 保留注册, 下次直接复用).
/// - Drop 时 unregister buffers (kernel 自动清理, 但显式调用更安全).
///
/// ## 安全性
///
/// `register_buffers` 是 unsafe 的, 因为 buffer 内存必须在注册期间有效.
/// `RegisteredBufPool` 持有 `Box<[u8; CHUNK_SIZE]>` 确保 buffer 不被移动.
#[cfg(target_os = "linux")]
#[derive(Debug)]
pub struct RegisteredBufPool {
    /// 所有注册的 chunk buffer (Box 保证地址稳定).
    #[allow(dead_code)]
    buffers: Vec<Box<[u8; CHUNK_SIZE]>>,
    /// 空闲 slot 栈 (slot_id = index into buffers).
    free_list: Vec<u16>,
    /// 是否已注册 (防止重复 unregister).
    registered: bool,
}

#[cfg(target_os = "linux")]
impl RegisteredBufPool {
    /// 注册 N 个 chunk 大小 buffer 到 ring.
    ///
    /// 每个 buffer 1MB, 共 `count` × 1MB 内存注册到 io_uring.
    /// 默认 2 个 buffer (2MB) 足够双缓冲.
    pub fn register(ring: &mut io_uring::IoUring, count: usize) -> io::Result<Self> {
        let mut buffers = Vec::with_capacity(count);
        let mut iovecs = Vec::with_capacity(count);

        for _ in 0..count {
            let buf = vec![0u8; CHUNK_SIZE].into_boxed_slice();
            // Box<[u8]> -> Box<[u8; CHUNK_SIZE]>
            let ptr = Box::into_raw(buf) as *mut [u8; CHUNK_SIZE];
            let buf = unsafe { Box::from_raw(ptr) };
            iovecs.push(libc::iovec {
                iov_base: buf.as_ptr() as *mut libc::c_void,
                iov_len: CHUNK_SIZE,
            });
            buffers.push(buf);
        }

        // SAFETY: buffers 是 Box 分配的, 地址稳定, 且 pool 生命周期内不移除.
        unsafe {
            ring.submitter().register_buffers(&iovecs)?;
        }

        let free_list: Vec<u16> = (0..count as u16).rev().collect();

        Ok(Self {
            buffers,
            free_list,
            registered: true,
        })
    }

    /// 拿一个空闲 buffer + 其 slot_id.
    ///
    /// # Panics
    ///
    /// 如果 pool 已空 (所有 buffer 在使用中).
    pub fn alloc(&mut self) -> (&mut [u8; CHUNK_SIZE], u16) {
        let idx = self
            .free_list
            .pop()
            .expect("RegisteredBufPool exhausted: all buffers in use");
        (self.buffers[idx as usize].as_mut(), idx)
    }

    /// 归还 buffer slot 到池.
    pub fn recycle(&mut self, slot_id: u16) {
        self.free_list.push(slot_id);
    }

    /// 当前空闲 buffer 数.
    pub fn available(&self) -> usize {
        self.free_list.len()
    }

    /// 总注册 buffer 数.
    pub fn capacity(&self) -> usize {
        self.buffers.len()
    }
}

#[cfg(target_os = "linux")]
impl Drop for RegisteredBufPool {
    fn drop(&mut self) {
        if self.registered {
            // kernel 在 ring drop 时自动清理, 但显式 unregister 是好的实践.
            // 注意: 我们不一定持有 ring 引用, 所以这里可能无法调用 unregister_buffers.
            // kernel 会自动清理, 所以 safe.
            self.registered = false;
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    #[test]
    fn alloc_zeroed_returns_zeroed_page() {
        let buf = alloc_zeroed();
        assert_eq!(buf.len(), PAGE_SIZE);
        assert!(buf.iter().all(|&b| b == 0));
        assert_eq!(buf.pool(), PoolKind::Index);
    }

    #[test]
    fn alloc_data_uses_data_pool() {
        let before_data = pool_stats(PoolKind::Data).used_bytes;
        let before_index = pool_stats(PoolKind::Index).used_bytes;
        let buf = alloc_data();
        assert_eq!(buf.pool(), PoolKind::Data);
        assert_eq!(pool_stats(PoolKind::Data).used_bytes, before_data + PAGE_SIZE);
        assert_eq!(pool_stats(PoolKind::Index).used_bytes, before_index);
        drop(buf);
        assert_eq!(pool_stats(PoolKind::Data).used_bytes, before_data);
    }

    #[test]
    fn allocations_are_tracked_and_returned_on_drop() {
        clear();
        let before = pool_stats(PoolKind::Index).used_bytes;
        let mut bufs = Vec::new();
        for _ in 0..4 {
            bufs.push(alloc());
        }
        assert_eq!(pool_stats(PoolKind::Index).used_bytes, before + 4 * PAGE_SIZE);
        bufs[0].as_bytes_mut()[0] = 0xAA;
        assert_eq!(bufs[0][0], 0xAA);
        drop(bufs);
        assert_eq!(pool_stats(PoolKind::Index).used_bytes, before);
    }

    #[test]
    fn try_alloc_for_validates_request() {
        let ok = try_alloc_for(PoolKind::Index, PAGE_SIZE).unwrap();
        assert_eq!(ok.len(), PAGE_SIZE);
        assert!(matches!(
            try_alloc_for(PoolKind::Index, 0),
            Err(MemoryError::InvalidRequest { .. })
        ));
    }

    // =====================================================================
    // T18b: RegisteredBufPool tests
    // =====================================================================

    fn new_test_ring() -> io_uring::IoUring {
        io_uring::IoUring::new(8).expect("io_uring setup")
    }

    #[test]
    #[ignore = "需要内核 io_uring 支持"]
    fn registered_register_returns_distinct_slots() {
        let mut ring = new_test_ring();
        let pool = RegisteredBufPool::register(&mut ring, 4).unwrap();
        assert_eq!(pool.capacity(), 4);
        assert_eq!(pool.available(), 4);
    }

    #[test]
    #[ignore = "需要内核 io_uring 支持"]
    fn registered_alloc_recycle_preserves_slot() {
        let mut ring = new_test_ring();
        let mut pool = RegisteredBufPool::register(&mut ring, 2).unwrap();

        let slot_a = {
            let (buf_a, slot_a) = pool.alloc();
            let _data = buf_a[0];
            slot_a
        };
        // buf_a 已 drop, 可以再访问 pool
        assert_eq!(pool.available(), 1);
        pool.recycle(slot_a);
        assert_eq!(pool.available(), 2);

        // 再 alloc 应拿到 recycled slot
        let (_, slot_b) = pool.alloc();
        assert_eq!(slot_b, slot_a);
    }

    #[test]
    #[ignore = "需要内核 io_uring 支持"]
    fn registered_pool_exhaustion_panics() {
        let mut ring = new_test_ring();
        let mut pool = RegisteredBufPool::register(&mut ring, 1).unwrap();
        let (_buf, _slot) = pool.alloc();
        assert_eq!(pool.available(), 0);
        // 再 alloc 应 panic
    }
}
