//! Flexible in-memory manager: buddy root pool + logical pools with hard
//! reserves, elastic chunk accounting and pressure metrics.
//!
//! Scope: memory buffer ownership/allocation only. On-disk page layout,
//! pager/chunk geometry and persistent page sizes are separate concerns.

use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::cell::RefCell;
use std::collections::HashSet;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;

/// Base allocation unit (4 KiB). Pool requests are rounded up to this unit
/// and then to the next power-of-two number of units.
pub const BASE_UNIT: usize = 4 * 1024;

/// Minimal logical memory pools.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PoolKind {
    /// Index / B+Tree page buffers.
    Index,
    /// Data / segment / overflow buffers.
    Data,
}

impl PoolKind {
    pub const ALL: [PoolKind; 2] = [PoolKind::Index, PoolKind::Data];

    fn idx(self) -> usize {
        match self {
            PoolKind::Index => 0,
            PoolKind::Data => 1,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            PoolKind::Index => "index",
            PoolKind::Data => "data",
        }
    }
}

/// Pressure level derived from root chunk commitment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryPressure {
    Normal,
    Elevated,
    Critical,
}

impl MemoryPressure {
    pub fn as_str(self) -> &'static str {
        match self {
            MemoryPressure::Normal => "normal",
            MemoryPressure::Elevated => "elevated",
            MemoryPressure::Critical => "critical",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum MemoryError {
    #[error("invalid memory manager config: {0}")]
    InvalidConfig(String),
    #[error("invalid allocation request: {requested} bytes (max block {max_block} bytes)")]
    InvalidRequest { requested: usize, max_block: usize },
    #[error(
        "pool {pool:?} quota exceeded: requested {requested}, used {used} / limit {limit} bytes"
    )]
    PoolQuotaExceeded {
        pool: PoolKind,
        requested: usize,
        used: usize,
        limit: usize,
    },
    #[error(
        "out of memory for pool {pool:?}: requested {requested} bytes, {allocated_chunks}/{max_chunks} chunks allocated"
    )]
    OutOfMemory {
        pool: PoolKind,
        requested: usize,
        allocated_chunks: usize,
        max_chunks: usize,
    },
    #[error("system allocation failed for {size} bytes")]
    SystemAllocFailed { size: usize },
}

/// Configuration for one logical pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolConfig {
    pub min_reserve_bytes: usize,
    pub max_bytes: Option<usize>,
}

/// Root + per-pool configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryConfig {
    /// Arena/chunk size: power-of-two multiple of BASE_UNIT.
    pub chunk_size: usize,
    /// Hard upper bound of chunk memory allocated from the system. Must be a
    /// positive multiple of chunk_size.
    pub max_bytes: usize,
    pub index: PoolConfig,
    pub data: PoolConfig,
}

impl MemoryConfig {
    pub fn new(
        chunk_size: usize,
        max_bytes: usize,
        index_min_reserve_bytes: usize,
        data_min_reserve_bytes: usize,
    ) -> Self {
        Self {
            chunk_size,
            max_bytes,
            index: PoolConfig {
                min_reserve_bytes: index_min_reserve_bytes,
                max_bytes: None,
            },
            data: PoolConfig {
                min_reserve_bytes: data_min_reserve_bytes,
                max_bytes: None,
            },
        }
    }

    pub fn with_index_max(mut self, max_bytes: usize) -> Self {
        self.index.max_bytes = Some(max_bytes);
        self
    }

    pub fn with_data_max(mut self, max_bytes: usize) -> Self {
        self.data.max_bytes = Some(max_bytes);
        self
    }

    fn pool_cfg(&self, kind: PoolKind) -> PoolConfig {
        match kind {
            PoolKind::Index => self.index,
            PoolKind::Data => self.data,
        }
    }

    fn reserved_chunks(&self, kind: PoolKind) -> Result<usize, MemoryError> {
        let bytes = self.pool_cfg(kind).min_reserve_bytes;
        if bytes == 0 {
            return Ok(0);
        }
        bytes
            .checked_add(self.chunk_size - 1)
            .map(|v| v / self.chunk_size)
            .ok_or_else(|| MemoryError::InvalidConfig("min_reserve_bytes overflow".into()))
    }

    pub fn validate(&self) -> Result<(), MemoryError> {
        if self.chunk_size < BASE_UNIT
            || !self.chunk_size.is_power_of_two()
            || !self.chunk_size.is_multiple_of(BASE_UNIT)
        {
            return Err(MemoryError::InvalidConfig(format!(
                "chunk_size {} must be a power-of-two multiple of {BASE_UNIT}",
                self.chunk_size
            )));
        }
        if self.max_bytes == 0 || !self.max_bytes.is_multiple_of(self.chunk_size) {
            return Err(MemoryError::InvalidConfig(format!(
                "max_bytes {} must be a positive multiple of chunk_size {}",
                self.max_bytes, self.chunk_size
            )));
        }
        let max_chunks = self.max_bytes / self.chunk_size;
        let mut reserved_total = 0usize;
        for kind in PoolKind::ALL {
            let cfg = self.pool_cfg(kind);
            if let Some(limit) = cfg.max_bytes
                && limit < cfg.min_reserve_bytes
            {
                return Err(MemoryError::InvalidConfig(format!(
                    "{} max_bytes {limit} is smaller than min_reserve_bytes {}",
                    kind.as_str(),
                    cfg.min_reserve_bytes
                )));
            }
            let rc = self.reserved_chunks(kind)?;
            reserved_total = reserved_total
                .checked_add(rc)
                .ok_or_else(|| MemoryError::InvalidConfig("reserved chunks overflow".into()))?;
        }
        if reserved_total > max_chunks {
            return Err(MemoryError::InvalidConfig(format!(
                "reserved chunks {reserved_total} exceed max chunks {max_chunks}"
            )));
        }
        Ok(())
    }
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self::new(
            1024 * 1024,
            64 * 1024 * 1024,
            8 * 1024 * 1024,
            16 * 1024 * 1024,
        )
    }
}

/// Per-pool observability snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolStats {
    pub kind: PoolKind,
    pub min_reserve_bytes: usize,
    /// Effective reservation after rounding up to chunk granularity.
    pub reserved_bytes: usize,
    pub reserved_chunks: usize,
    pub owned_chunks: usize,
    pub elastic_chunks: usize,
    pub used_bytes: usize,
    pub peak_bytes: usize,
    /// Free byte capacity inside currently owned chunks.
    pub free_bytes: usize,
    pub alloc_count: u64,
    pub free_count: u64,
    pub alloc_failed: u64,
    pub chunks_acquired: u64,
    pub chunks_returned: u64,
}

/// Root memory manager snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemorySnapshot {
    pub chunk_size: usize,
    pub max_bytes: usize,
    pub max_chunks: usize,
    /// Chunks currently backed by system memory (owned by pools or free root).
    pub allocated_chunks: usize,
    /// Chunks cached in the root free list and ready for reuse.
    pub free_chunks: usize,
    pub reserved_chunks_total: usize,
    pub elastic_cap: usize,
    pub used_bytes: usize,
    pub peak_bytes: usize,
    pub grow_count: u64,
    pub trim_count: u64,
    pub total_alloc_count: u64,
    pub total_free_count: u64,
    pub total_alloc_failed: u64,
    pub pressure: MemoryPressure,
}

struct ChunkMemory {
    ptr: *mut u8,
    len: usize,
}

impl ChunkMemory {
    fn new(len: usize) -> Result<Self, MemoryError> {
        let layout = Layout::from_size_align(len, BASE_UNIT)
            .map_err(|_| MemoryError::SystemAllocFailed { size: len })?;
        let ptr = unsafe { alloc_zeroed(layout) };
        if ptr.is_null() {
            return Err(MemoryError::SystemAllocFailed { size: len });
        }
        Ok(Self { ptr, len })
    }
}

impl Drop for ChunkMemory {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            if let Ok(layout) = Layout::from_size_align(self.len, BASE_UNIT) {
                unsafe { dealloc(self.ptr, layout) };
            }
            self.ptr = std::ptr::null_mut();
        }
    }
}

/// Per-chunk buddy allocator over units (power of two) base blocks.
struct Buddy {
    units: usize,
    max_order: u8,
    free: Vec<Vec<usize>>,
    free_sets: Vec<HashSet<usize>>,
    free_units: usize,
}

impl Buddy {
    fn new(units: usize) -> Self {
        debug_assert!(units.is_power_of_two());
        let max_order = units.trailing_zeros() as u8;
        let mut free = vec![Vec::new(); max_order as usize + 1];
        let mut free_sets = vec![HashSet::new(); max_order as usize + 1];
        free[max_order as usize].push(0);
        free_sets[max_order as usize].insert(0);
        Self {
            units,
            max_order,
            free,
            free_sets,
            free_units: units,
        }
    }

    fn reset(&mut self) {
        let units = self.units;
        *self = Buddy::new(units);
    }

    fn alloc(&mut self, order: u8) -> Option<usize> {
        if order > self.max_order {
            return None;
        }
        let mut k = order as usize;
        while k <= self.max_order as usize && self.free[k].is_empty() {
            k += 1;
        }
        if k > self.max_order as usize {
            return None;
        }
        let offset = self.free[k].pop().expect("non-empty free list");
        self.free_sets[k].remove(&offset);
        let mut cur = k;
        while cur > order as usize {
            cur -= 1;
            let buddy = offset + (1usize << cur);
            self.free[cur].push(buddy);
            self.free_sets[cur].insert(buddy);
        }
        self.free_units -= 1usize << order;
        Some(offset)
    }

    fn release(&mut self, mut offset: usize, mut order: u8) {
        debug_assert!(order <= self.max_order);
        debug_assert!((1usize << order) <= self.units);
        debug_assert!(offset.is_multiple_of(1usize << order));
        debug_assert!(offset + (1usize << order) <= self.units);
        debug_assert!(!self.free_sets[order as usize].contains(&offset));
        self.free_units += 1usize << order;
        while order < self.max_order {
            let buddy = offset ^ (1usize << order);
            if self.free_sets[order as usize].remove(&buddy) {
                if let Some(pos) = self.free[order as usize].iter().position(|&x| x == buddy) {
                    self.free[order as usize].swap_remove(pos);
                }
                offset = offset.min(buddy);
                order += 1;
            } else {
                break;
            }
        }
        self.free[order as usize].push(offset);
        self.free_sets[order as usize].insert(offset);
    }

    fn is_empty(&self) -> bool {
        self.free_units == self.units
    }
}

struct ChunkSlot {
    mem: ChunkMemory,
    buddy: Buddy,
    owner: Option<PoolKind>,
}

struct PoolState {
    kind: PoolKind,
    min_reserve_bytes: usize,
    reserved_chunks: usize,
    max_bytes: Option<usize>,
    owned_chunks: Vec<usize>,
    used_bytes: usize,
    peak_bytes: usize,
    alloc_count: u64,
    free_count: u64,
    alloc_failed: u64,
    chunks_acquired: u64,
    chunks_returned: u64,
}

impl PoolState {
    fn new(kind: PoolKind, cfg: PoolConfig, reserved_chunks: usize) -> Self {
        Self {
            kind,
            min_reserve_bytes: cfg.min_reserve_bytes,
            reserved_chunks,
            max_bytes: cfg.max_bytes,
            owned_chunks: Vec::new(),
            used_bytes: 0,
            peak_bytes: 0,
            alloc_count: 0,
            free_count: 0,
            alloc_failed: 0,
            chunks_acquired: 0,
            chunks_returned: 0,
        }
    }

    fn elastic_chunks(&self) -> usize {
        self.owned_chunks.len().saturating_sub(self.reserved_chunks)
    }
}

struct Inner {
    cfg: MemoryConfig,
    base_units: usize,
    max_order: u8,
    max_chunks: usize,
    reserved_chunks_total: usize,
    elastic_cap: usize,
    pools: [PoolState; 2],
    chunks: Vec<Option<ChunkSlot>>,
    free_root_chunks: Vec<usize>,
    allocated_chunks: usize,
    used_bytes: usize,
    peak_bytes: usize,
    grow_count: u64,
    trim_count: u64,
    total_alloc_count: u64,
    total_free_count: u64,
    total_alloc_failed: u64,
}

struct AllocMeta {
    chunk_idx: usize,
    offset_units: usize,
    order: u8,
    block_len: usize,
    ptr: *mut u8,
}

impl Inner {
    fn new(cfg: MemoryConfig) -> Result<Self, MemoryError> {
        cfg.validate()?;
        let base_units = cfg.chunk_size / BASE_UNIT;
        let max_order = base_units.trailing_zeros() as u8;
        let max_chunks = cfg.max_bytes / cfg.chunk_size;
        let index_rc = cfg.reserved_chunks(PoolKind::Index)?;
        let data_rc = cfg.reserved_chunks(PoolKind::Data)?;
        let reserved_chunks_total = index_rc + data_rc;
        let elastic_cap = max_chunks - reserved_chunks_total;
        let pools = [
            PoolState::new(PoolKind::Index, cfg.index, index_rc),
            PoolState::new(PoolKind::Data, cfg.data, data_rc),
        ];
        Ok(Self {
            cfg,
            base_units,
            max_order,
            max_chunks,
            reserved_chunks_total,
            elastic_cap,
            pools,
            chunks: Vec::new(),
            free_root_chunks: Vec::new(),
            allocated_chunks: 0,
            used_bytes: 0,
            peak_bytes: 0,
            grow_count: 0,
            trim_count: 0,
            total_alloc_count: 0,
            total_free_count: 0,
            total_alloc_failed: 0,
        })
    }

    fn pressure_for(&self, allocated_chunks: usize) -> MemoryPressure {
        if self.max_chunks == 0 {
            return MemoryPressure::Critical;
        }
        if allocated_chunks * 100 >= self.max_chunks * 90 {
            MemoryPressure::Critical
        } else if allocated_chunks * 100 >= self.max_chunks * 75 {
            MemoryPressure::Elevated
        } else {
            MemoryPressure::Normal
        }
    }

    fn alloc(&mut self, kind: PoolKind, requested: usize) -> Result<AllocMeta, MemoryError> {
        let chunk_size = self.cfg.chunk_size;
        if requested == 0 || requested > chunk_size {
            let pool = &mut self.pools[kind.idx()];
            pool.alloc_failed += 1;
            self.total_alloc_failed += 1;
            return Err(MemoryError::InvalidRequest {
                requested,
                max_block: chunk_size,
            });
        }
        let units = requested.div_ceil(BASE_UNIT);
        let order = units.next_power_of_two().trailing_zeros() as u8;
        if order > self.max_order {
            let pool = &mut self.pools[kind.idx()];
            pool.alloc_failed += 1;
            self.total_alloc_failed += 1;
            return Err(MemoryError::InvalidRequest {
                requested,
                max_block: chunk_size,
            });
        }
        let block_len = BASE_UNIT << order;

        {
            let pool = &mut self.pools[kind.idx()];
            if let Some(limit) = pool.max_bytes
                && pool.used_bytes.saturating_add(block_len) > limit
            {
                pool.alloc_failed += 1;
                self.total_alloc_failed += 1;
                return Err(MemoryError::PoolQuotaExceeded {
                    pool: kind,
                    requested: block_len,
                    used: pool.used_bytes,
                    limit,
                });
            }
        }

        let Inner {
            pools,
            chunks,
            free_root_chunks,
            allocated_chunks,
            max_chunks,
            elastic_cap,
            base_units,
            max_order: _,
            grow_count,
            used_bytes,
            peak_bytes,
            total_alloc_count,
            total_alloc_failed,
            ..
        } = self;
        let elastic_used: usize = pools.iter().map(|p| p.elastic_chunks()).sum();
        let pool = &mut pools[kind.idx()];

        let mut found: Option<(usize, usize)> = None;
        for &ci in &pool.owned_chunks {
            if let Some(slot) = chunks.get_mut(ci).and_then(|c| c.as_mut())
                && let Some(off) = slot.buddy.alloc(order)
            {
                found = Some((ci, off));
                break;
            }
        }

        let (chunk_idx, offset_units) = if let Some((ci, off)) = found {
            (ci, off)
        } else {
            let is_reserved = pool.owned_chunks.len() < pool.reserved_chunks;
            if !is_reserved {
                if let Some(limit) = pool.max_bytes {
                    let max_owned = limit.div_ceil(chunk_size);
                    if pool.owned_chunks.len() >= max_owned {
                        pool.alloc_failed += 1;
                        *total_alloc_failed += 1;
                        return Err(MemoryError::PoolQuotaExceeded {
                            pool: kind,
                            requested: block_len,
                            used: pool.used_bytes,
                            limit,
                        });
                    }
                }
                if elastic_used >= *elastic_cap {
                    pool.alloc_failed += 1;
                    *total_alloc_failed += 1;
                    return Err(MemoryError::OutOfMemory {
                        pool: kind,
                        requested: block_len,
                        allocated_chunks: *allocated_chunks,
                        max_chunks: *max_chunks,
                    });
                }
            }

            let ci = if let Some(ci) = free_root_chunks.pop() {
                let slot = chunks[ci]
                    .as_mut()
                    .expect("free root chunk slot must exist");
                slot.owner = Some(kind);
                slot.buddy.reset();
                ci
            } else if *allocated_chunks < *max_chunks {
                let mem = match ChunkMemory::new(chunk_size) {
                    Ok(m) => m,
                    Err(e) => {
                        pool.alloc_failed += 1;
                        *total_alloc_failed += 1;
                        return Err(e);
                    }
                };
                let slot = ChunkSlot {
                    mem,
                    buddy: Buddy::new(*base_units),
                    owner: Some(kind),
                };
                chunks.push(Some(slot));
                *allocated_chunks += 1;
                *grow_count += 1;
                chunks.len() - 1
            } else {
                pool.alloc_failed += 1;
                *total_alloc_failed += 1;
                return Err(MemoryError::OutOfMemory {
                    pool: kind,
                    requested: block_len,
                    allocated_chunks: *allocated_chunks,
                    max_chunks: *max_chunks,
                });
            };
            pool.owned_chunks.push(ci);
            pool.chunks_acquired += 1;
            let slot = chunks[ci].as_mut().expect("chunk exists");
            let off = slot
                .buddy
                .alloc(order)
                .expect("fresh or reset chunk has free block");
            (ci, off)
        };

        let slot = chunks[chunk_idx].as_ref().expect("chunk exists");
        let ptr = unsafe { slot.mem.ptr.add(offset_units * BASE_UNIT) };
        pool.used_bytes += block_len;
        pool.peak_bytes = pool.peak_bytes.max(pool.used_bytes);
        pool.alloc_count += 1;
        *used_bytes += block_len;
        *peak_bytes = (*peak_bytes).max(*used_bytes);
        *total_alloc_count += 1;
        Ok(AllocMeta {
            chunk_idx,
            offset_units,
            order,
            block_len,
            ptr,
        })
    }

    fn free(&mut self, kind: PoolKind, chunk_idx: usize, offset_units: usize, order: u8) {
        let Inner {
            pools,
            chunks,
            free_root_chunks,
            used_bytes,
            total_free_count,
            ..
        } = self;
        let pool = &mut pools[kind.idx()];
        let Some(slot) = chunks.get_mut(chunk_idx).and_then(|c| c.as_mut()) else {
            debug_assert!(false, "free on missing chunk {chunk_idx}");
            return;
        };
        let block_len = BASE_UNIT << order;
        slot.buddy.release(offset_units, order);
        debug_assert!(pool.used_bytes >= block_len);
        pool.used_bytes = pool.used_bytes.saturating_sub(block_len);
        pool.free_count += 1;
        *used_bytes = used_bytes.saturating_sub(block_len);
        *total_free_count += 1;
        if slot.buddy.is_empty()
            && pool.owned_chunks.len() > pool.reserved_chunks
            && let Some(pos) = pool.owned_chunks.iter().position(|&ci| ci == chunk_idx)
        {
            pool.owned_chunks.remove(pos);
            pool.chunks_returned += 1;
            if let Some(slot) = chunks[chunk_idx].as_mut() {
                slot.owner = None;
            }
            free_root_chunks.push(chunk_idx);
        }
    }

    fn pool_stats(&self, kind: PoolKind) -> PoolStats {
        let p = &self.pools[kind.idx()];
        let owned = p.owned_chunks.len();
        PoolStats {
            kind,
            min_reserve_bytes: p.min_reserve_bytes,
            reserved_bytes: p.reserved_chunks * self.cfg.chunk_size,
            reserved_chunks: p.reserved_chunks,
            owned_chunks: owned,
            elastic_chunks: p.elastic_chunks(),
            used_bytes: p.used_bytes,
            peak_bytes: p.peak_bytes,
            free_bytes: owned
                .saturating_mul(self.cfg.chunk_size)
                .saturating_sub(p.used_bytes),
            alloc_count: p.alloc_count,
            free_count: p.free_count,
            alloc_failed: p.alloc_failed,
            chunks_acquired: p.chunks_acquired,
            chunks_returned: p.chunks_returned,
        }
    }

    fn snapshot(&self) -> MemorySnapshot {
        MemorySnapshot {
            chunk_size: self.cfg.chunk_size,
            max_bytes: self.cfg.max_bytes,
            max_chunks: self.max_chunks,
            allocated_chunks: self.allocated_chunks,
            free_chunks: self.free_root_chunks.len(),
            reserved_chunks_total: self.reserved_chunks_total,
            elastic_cap: self.elastic_cap,
            used_bytes: self.used_bytes,
            peak_bytes: self.peak_bytes,
            grow_count: self.grow_count,
            trim_count: self.trim_count,
            total_alloc_count: self.total_alloc_count,
            total_free_count: self.total_free_count,
            total_alloc_failed: self.total_alloc_failed,
            pressure: self.pressure_for(self.allocated_chunks),
        }
    }

    fn trim_free_chunks(&mut self) -> usize {
        let mut trimmed = 0usize;
        while let Some(ci) = self.free_root_chunks.pop() {
            if let Some(slot) = self.chunks.get_mut(ci).and_then(|c| c.take()) {
                debug_assert!(slot.owner.is_none());
                debug_assert!(slot.buddy.is_empty());
                drop(slot);
                self.allocated_chunks -= 1;
                trimmed += 1;
            }
        }
        self.trim_count += trimmed as u64;
        trimmed
    }
}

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
    inner: Rc<RefCell<Inner>>,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn ranges_overlap(a: *const u8, alen: usize, b: *const u8, blen: usize) -> bool {
        let a0 = a as usize;
        let a1 = a0 + alen;
        let b0 = b as usize;
        let b1 = b0 + blen;
        a0 < b1 && b0 < a1
    }

    #[test]
    fn buddy_splits_allocates_and_merges() {
        let cfg = MemoryConfig::new(64 * 1024, 64 * 1024, 64 * 1024, 0);
        let mgr = MemoryManager::new(cfg).unwrap();
        let a = mgr.alloc(PoolKind::Index, 16 * 1024).unwrap();
        let b = mgr.alloc(PoolKind::Index, 16 * 1024).unwrap();
        let c = mgr.alloc(PoolKind::Index, 8 * 1024).unwrap();
        let d = mgr.alloc(PoolKind::Index, 4 * 1024).unwrap();
        assert_eq!(a.len(), 16 * 1024);
        assert_eq!(b.len(), 16 * 1024);
        assert_eq!(c.len(), 8 * 1024);
        assert_eq!(d.len(), 4 * 1024);
        let blocks = [&a, &b, &c, &d];
        for blk in blocks {
            assert_eq!(blk.as_ptr() as usize % BASE_UNIT, 0);
        }
        for i in 0..blocks.len() {
            for j in i + 1..blocks.len() {
                assert!(
                    !ranges_overlap(
                        blocks[i].as_ptr(),
                        blocks[i].len(),
                        blocks[j].as_ptr(),
                        blocks[j].len()
                    ),
                    "blocks overlap: {:?} {:?}",
                    blocks[i],
                    blocks[j]
                );
            }
        }
        let mut d_mut = d;
        d_mut.as_mut_slice().fill(0xAA);
        let mut a_mut = a;
        a_mut.as_mut_slice().fill(0x55);
        assert!(d_mut.iter().all(|&x| x == 0xAA));
        assert!(a_mut.iter().all(|&x| x == 0x55));
        let snap_before = mgr.snapshot();
        assert_eq!(snap_before.allocated_chunks, 1);
        drop((a_mut, b, c, d_mut));
        let big = mgr.alloc(PoolKind::Index, 32 * 1024).unwrap();
        assert_eq!(big.len(), 32 * 1024);
        assert_eq!(mgr.snapshot().allocated_chunks, 1);
        assert_eq!(mgr.stats(PoolKind::Index).peak_bytes, 44 * 1024);
        drop(big);
    }

    #[test]
    fn reservations_are_isolated_between_index_and_data() {
        let cfg = MemoryConfig::new(64 * 1024, 192 * 1024, 64 * 1024, 64 * 1024);
        let mgr = MemoryManager::new(cfg).unwrap();
        let d1 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
        let d2 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
        assert_eq!(mgr.stats(PoolKind::Data).elastic_chunks, 1);
        let err = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap_err();
        assert!(
            matches!(
                err,
                MemoryError::OutOfMemory {
                    pool: PoolKind::Data,
                    ..
                }
            ),
            "{err}"
        );
        let i1 = mgr.alloc(PoolKind::Index, 32 * 1024).unwrap();
        assert_eq!(i1.len(), 32 * 1024);
        assert_eq!(mgr.stats(PoolKind::Index).owned_chunks, 1);
        assert_eq!(mgr.snapshot().allocated_chunks, 3);
        assert_eq!(mgr.pressure(), MemoryPressure::Critical);

        drop(d2);
        assert_eq!(mgr.stats(PoolKind::Data).chunks_returned, 1);
        assert_eq!(mgr.snapshot().free_chunks, 1);
        drop(d1);
        assert_eq!(mgr.stats(PoolKind::Data).owned_chunks, 1);
        let grown_before = mgr.snapshot().grow_count;
        let i2 = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap();
        assert_eq!(i2.len(), 64 * 1024);
        assert_eq!(mgr.snapshot().grow_count, grown_before);
        drop((i1, i2));
    }

    #[test]
    fn pool_quota_and_root_growth_trim() {
        let cfg = MemoryConfig::new(64 * 1024, 256 * 1024, 0, 0).with_data_max(128 * 1024);
        let mgr = MemoryManager::new(cfg).unwrap();
        let d1 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
        let d2 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
        let err = mgr.alloc(PoolKind::Data, 32 * 1024).unwrap_err();
        assert!(
            matches!(
                err,
                MemoryError::PoolQuotaExceeded {
                    pool: PoolKind::Data,
                    ..
                }
            ),
            "{err}"
        );
        assert_eq!(mgr.stats(PoolKind::Data).alloc_failed, 1);
        let i1 = mgr.alloc(PoolKind::Index, 32 * 1024).unwrap();
        let i2 = mgr.alloc(PoolKind::Index, 32 * 1024).unwrap();
        assert_eq!(mgr.snapshot().allocated_chunks, 3);
        assert_eq!(mgr.pressure(), MemoryPressure::Elevated);
        let i3 = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap();
        assert_eq!(mgr.snapshot().allocated_chunks, 4);
        assert_eq!(mgr.pressure(), MemoryPressure::Critical);
        let err = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap_err();
        assert!(matches!(err, MemoryError::OutOfMemory { .. }), "{err}");

        // Index pool max_bytes is also enforced independently.
        let cfg = MemoryConfig::new(64 * 1024, 128 * 1024, 0, 0).with_index_max(32 * 1024);
        let mgr_i = MemoryManager::new(cfg).unwrap();
        let ok = mgr_i.alloc(PoolKind::Index, 32 * 1024).unwrap();
        let err = mgr_i.alloc(PoolKind::Index, 32 * 1024).unwrap_err();
        assert!(
            matches!(
                err,
                MemoryError::PoolQuotaExceeded {
                    pool: PoolKind::Index,
                    ..
                }
            ),
            "{err}"
        );
        drop(ok);

        drop((d1, d2, i1, i2, i3));
        assert!(mgr.snapshot().free_chunks >= 1);
        let trimmed = mgr.trim();
        assert!(trimmed >= 1);
        assert_eq!(mgr.snapshot().free_chunks, 0);
        let grown = mgr.snapshot().grow_count;
        let again = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap();
        assert!(mgr.snapshot().grow_count > grown);
        drop(again);
    }

    #[test]
    fn config_validation_and_invalid_requests() {
        assert!(MemoryManager::new(MemoryConfig::new(1000, 1000, 0, 0)).is_err());
        assert!(MemoryManager::new(MemoryConfig::new(64 * 1024, 100_000, 0, 0)).is_err());
        assert!(
            MemoryManager::new(MemoryConfig::new(64 * 1024, 64 * 1024, 128 * 1024, 0)).is_err()
        );
        let mgr = MemoryManager::new(MemoryConfig::new(64 * 1024, 64 * 1024, 0, 0)).unwrap();
        assert!(matches!(
            mgr.alloc(PoolKind::Index, 0),
            Err(MemoryError::InvalidRequest { .. })
        ));
        assert!(matches!(
            mgr.alloc(PoolKind::Index, 128 * 1024),
            Err(MemoryError::InvalidRequest { .. })
        ));
        let b = mgr.alloc(PoolKind::Index, 5000).unwrap();
        assert_eq!(b.len(), 8 * 1024);
        assert_eq!(b.order(), 1);
        let s = mgr.stats(PoolKind::Index);
        assert_eq!(s.used_bytes, 8 * 1024);
        assert_eq!(s.alloc_failed, 2);
        drop(b);
        assert_eq!(mgr.stats(PoolKind::Index).used_bytes, 0);
    }

    #[test]
    fn block_keeps_manager_alive_and_returns_memory_on_drop() {
        let mgr = MemoryManager::new(MemoryConfig::new(64 * 1024, 64 * 1024, 0, 0)).unwrap();
        let weak = Rc::downgrade(&mgr.inner);
        let mut blocks = Vec::new();
        for i in 0..4u8 {
            let mut b = mgr.alloc(PoolKind::Data, 16 * 1024).unwrap();
            b.as_mut_slice().fill(i);
            blocks.push(b);
        }
        assert_eq!(mgr.stats(PoolKind::Data).used_bytes, 64 * 1024);
        // Drop the only manager handle: live PoolBlocks must keep the inner
        // allocator alive.
        drop(mgr);
        assert!(weak.upgrade().is_some(), "blocks must keep manager alive");
        for (i, b) in blocks.iter().enumerate() {
            assert!(b.iter().all(|&x| x == i as u8));
        }
        // Dropping the last block returns memory and drops the inner manager.
        drop(blocks);
        assert!(
            weak.upgrade().is_none(),
            "manager must drop after last block"
        );
    }

    #[test]
    fn trim_never_releases_chunks_with_live_blocks() {
        let cfg = MemoryConfig::new(64 * 1024, 128 * 1024, 0, 0);
        let mgr = MemoryManager::new(cfg).unwrap();
        let live = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
        let temporary = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
        drop(temporary);
        assert_eq!(mgr.snapshot().free_chunks, 1);
        let trimmed = mgr.trim();
        assert_eq!(trimmed, 1);
        assert_eq!(mgr.snapshot().free_chunks, 0);
        assert_eq!(mgr.snapshot().allocated_chunks, 1);
        let mut live = live;
        live.as_mut_slice()[0] = 0x5A;
        assert_eq!(live[0], 0x5A);
        drop(live);
        assert_eq!(mgr.stats(PoolKind::Data).used_bytes, 0);
        assert_eq!(mgr.snapshot().free_chunks, 1);
        assert_eq!(mgr.trim(), 1);
        assert_eq!(mgr.snapshot().allocated_chunks, 0);
    }

    #[test]
    fn order_zero_chunk_and_zero_elastic_cap() {
        let cfg = MemoryConfig::new(BASE_UNIT, BASE_UNIT, BASE_UNIT, 0);
        let mgr = MemoryManager::new(cfg).unwrap();
        let b = mgr.alloc(PoolKind::Index, 1).unwrap();
        assert_eq!(b.order(), 0);
        assert_eq!(b.len(), BASE_UNIT);
        assert!(mgr.alloc(PoolKind::Index, BASE_UNIT).is_err());
        drop(b);
        assert_eq!(mgr.stats(PoolKind::Index).used_bytes, 0);

        let cfg = MemoryConfig::new(64 * 1024, 128 * 1024, 64 * 1024, 64 * 1024);
        let mgr = MemoryManager::new(cfg).unwrap();
        let d1 = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap();
        let err = mgr.alloc(PoolKind::Data, 64 * 1024).unwrap_err();
        assert!(matches!(err, MemoryError::OutOfMemory { .. }), "{err}");
        let i1 = mgr.alloc(PoolKind::Index, 64 * 1024).unwrap();
        assert_eq!(mgr.snapshot().allocated_chunks, 2);
        drop((d1, i1));
    }
}
