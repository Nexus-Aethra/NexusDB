use std::alloc::{Layout, alloc_zeroed, dealloc};
use std::collections::HashSet;

use super::config::{BASE_UNIT, MemoryError, PoolConfig, PoolKind};

pub(super) struct ChunkMemory {
    pub(super) ptr: *mut u8,
    pub(super) len: usize,
}

impl ChunkMemory {
    pub(super) fn new(len: usize) -> Result<Self, MemoryError> {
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
pub(super) struct Buddy {
    units: usize,
    max_order: u8,
    free: Vec<Vec<usize>>,
    free_sets: Vec<HashSet<usize>>,
    free_units: usize,
}

impl Buddy {
    pub(super) fn new(units: usize) -> Self {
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

    pub(super) fn reset(&mut self) {
        let units = self.units;
        *self = Buddy::new(units);
    }

    pub(super) fn alloc(&mut self, order: u8) -> Option<usize> {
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

    pub(super) fn release(&mut self, mut offset: usize, mut order: u8) {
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

    pub(super) fn is_empty(&self) -> bool {
        self.free_units == self.units
    }
}

pub(super) struct ChunkSlot {
    pub(super) mem: ChunkMemory,
    pub(super) buddy: Buddy,
    pub(super) owner: Option<PoolKind>,
}

pub(super) struct PoolState {
    pub(super) kind: PoolKind,
    pub(super) min_reserve_bytes: usize,
    pub(super) reserved_chunks: usize,
    pub(super) max_bytes: Option<usize>,
    pub(super) owned_chunks: Vec<usize>,
    pub(super) used_bytes: usize,
    pub(super) peak_bytes: usize,
    pub(super) alloc_count: u64,
    pub(super) free_count: u64,
    pub(super) alloc_failed: u64,
    pub(super) chunks_acquired: u64,
    pub(super) chunks_returned: u64,
}

impl PoolState {
    pub(super) fn new(kind: PoolKind, cfg: PoolConfig, reserved_chunks: usize) -> Self {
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

    pub(super) fn elastic_chunks(&self) -> usize {
        self.owned_chunks.len().saturating_sub(self.reserved_chunks)
    }
}
