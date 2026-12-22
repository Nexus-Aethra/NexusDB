use super::buddy::{Buddy, ChunkMemory, ChunkSlot, PoolState};
use super::config::{
    BASE_UNIT, MemoryConfig, MemoryError, MemoryPressure, MemorySnapshot, PoolKind, PoolStats,
};

pub(super) struct Inner {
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

pub(super) struct AllocMeta {
    pub(super) chunk_idx: usize,
    pub(super) offset_units: usize,
    pub(super) order: u8,
    pub(super) block_len: usize,
    pub(super) ptr: *mut u8,
}

impl Inner {
    pub(super) fn new(cfg: MemoryConfig) -> Result<Self, MemoryError> {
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

    pub(super) fn alloc(
        &mut self,
        kind: PoolKind,
        requested: usize,
    ) -> Result<AllocMeta, MemoryError> {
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

    pub(super) fn free(
        &mut self,
        kind: PoolKind,
        chunk_idx: usize,
        offset_units: usize,
        order: u8,
    ) {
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

    pub(super) fn pool_stats(&self, kind: PoolKind) -> PoolStats {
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

    pub(super) fn snapshot(&self) -> MemorySnapshot {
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

    pub(super) fn trim_free_chunks(&mut self) -> usize {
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
