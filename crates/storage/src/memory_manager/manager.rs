use std::cell::RefCell;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

use super::allocator::Inner;
use super::config::{
    MemoryConfig, MemoryError, MemoryPressure, MemorySnapshot, PoolKind, PoolStats,
};

/// A single memory block allocated from a logical pool.
///
/// The block owns the allocation until dropped; dropping returns it to its
/// pool (and may return the empty elastic chunk to the root pool). The backing
/// chunk memory is 4 KiB aligned and blocks are disjoint.
pub struct PoolBlock {
    inner: Rc<RefCell<Inner>>,
    pool: PoolKind,
    chunk_idx: usize,
    offset_units: usize,
    order: u8,
    len: usize,
    ptr: *mut u8,
}

impl PoolBlock {
    pub fn pool(&self) -> PoolKind {
        self.pool
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn chunk_index(&self) -> usize {
        self.chunk_idx
    }

    pub fn offset_units(&self) -> usize {
        self.offset_units
    }

    pub fn order(&self) -> u8 {
        self.order
    }

    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.len) }
    }
}

impl Deref for PoolBlock {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl DerefMut for PoolBlock {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.as_mut_slice()
    }
}

impl Drop for PoolBlock {
    fn drop(&mut self) {
        let mut inner = self.inner.borrow_mut();
        inner.free(self.pool, self.chunk_idx, self.offset_units, self.order);
    }
}

impl std::fmt::Debug for PoolBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolBlock")
            .field("pool", &self.pool)
            .field("chunk_idx", &self.chunk_idx)
            .field("offset_units", &self.offset_units)
            .field("order", &self.order)
            .field("len", &self.len)
            .finish()
    }
}

/// Flexible in-memory allocator with a buddy root pool and logical pools.
/// Single-threaded by design (shard thread); cloning shares the same manager.
#[derive(Clone)]
pub struct MemoryManager {
    pub(super) inner: Rc<RefCell<Inner>>,
}

impl MemoryManager {
    pub fn new(cfg: MemoryConfig) -> Result<Self, MemoryError> {
        Ok(Self {
            inner: Rc::new(RefCell::new(Inner::new(cfg)?)),
        })
    }

    pub fn alloc(&self, pool: PoolKind, bytes: usize) -> Result<PoolBlock, MemoryError> {
        let meta = self.inner.borrow_mut().alloc(pool, bytes)?;
        Ok(PoolBlock {
            inner: Rc::clone(&self.inner),
            pool,
            chunk_idx: meta.chunk_idx,
            offset_units: meta.offset_units,
            order: meta.order,
            len: meta.block_len,
            ptr: meta.ptr,
        })
    }

    pub fn stats(&self, pool: PoolKind) -> PoolStats {
        self.inner.borrow().pool_stats(pool)
    }

    pub fn snapshot(&self) -> MemorySnapshot {
        self.inner.borrow().snapshot()
    }

    pub fn pressure(&self) -> MemoryPressure {
        self.inner.borrow().snapshot().pressure
    }

    /// Release root free-list chunks back to the system allocator. Chunks with
    /// live blocks are never touched.
    pub fn trim(&self) -> usize {
        self.inner.borrow_mut().trim_free_chunks()
    }
}

impl Default for MemoryManager {
    fn default() -> Self {
        Self::new(MemoryConfig::default()).expect("default memory config must be valid")
    }
}
