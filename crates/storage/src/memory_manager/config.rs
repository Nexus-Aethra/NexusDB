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

    pub(super) fn idx(self) -> usize {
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

    pub(super) fn reserved_chunks(&self, kind: PoolKind) -> Result<usize, MemoryError> {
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
