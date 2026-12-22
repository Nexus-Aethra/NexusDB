use std::io;

use thiserror::Error;

use crate::vector::{ChunkId, ExtentId};

pub type CommitEpoch = u64;

const MIB: u64 = 1024 * 1024;

/// Physical location of a vector buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BufferTier {
    HostRam,
    Nvme,
    DeviceMemory,
}

/// Vector-specific pressure. This intentionally does not reuse
/// `memory_manager::MemoryPressure`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VectorPressure {
    #[default]
    Normal,
    Elevated,
    Critical,
}

/// Object classes have independent Host RAM budgets. Centroids and codebooks
/// are mandatory pins; vector bodies and codes are replaceable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum VectorObjectKind {
    #[default]
    VectorBody,
    IndexData,
    PostingList,
    QuantizedCode,
    Centroid,
    Codebook,
}

impl VectorObjectKind {
    pub const fn requires_pin(self) -> bool {
        matches!(self, Self::Centroid | Self::Codebook)
    }

    pub(super) const fn uses_index_budget(self) -> bool {
        !matches!(self, Self::VectorBody)
    }
}

/// Describes one immutable extent range. In v1 an extent is one cache chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BufferDescriptor {
    pub tier: BufferTier,
    pub arena_id: u64,
    pub extent_id: ExtentId,
    pub offset: u64,
    pub len: u64,
    pub alignment: usize,
    pub epoch: CommitEpoch,
    pub generation: u64,
}

impl BufferDescriptor {
    pub const fn chunk_id(&self) -> ChunkId {
        if self.arena_id == 0 {
            self.extent_id
        } else {
            self.arena_id.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ self.extent_id
        }
    }
}

/// Per-shard limits. Defaults are the Phase 1 contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VectorBudget {
    pub host_vector_cache_bytes: u64,
    pub host_index_cache_bytes: u64,
    pub max_pinned_bytes: u64,
    pub max_inflight_reads: usize,
    pub max_chunk_bytes: u64,
}

impl Default for VectorBudget {
    fn default() -> Self {
        Self {
            host_vector_cache_bytes: 512 * MIB,
            host_index_cache_bytes: 128 * MIB,
            max_pinned_bytes: 128 * MIB,
            max_inflight_reads: 16,
            max_chunk_bytes: 8 * MIB,
        }
    }
}

/// Statistics exposed to placement decisions and diagnostics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ChunkStats {
    pub hits: u64,
    pub misses: u64,
    pub resident: bool,
    pub pinned: bool,
    pub mandatory_pin: bool,
    pub kind: VectorObjectKind,
}

/// Placement policy contract. LRU and Clock are both provided.
pub trait PlacementPolicy: Send + Sync {
    fn initial_tier(&self, kind: VectorObjectKind) -> BufferTier;

    fn should_promote(&self, chunk: ChunkId, stats: &ChunkStats) -> bool;

    fn should_evict(&self, chunk: ChunkId, pressure: VectorPressure) -> bool;

    fn must_pin(&self, kind: VectorObjectKind) -> bool {
        kind.requires_pin()
    }

    fn is_clock(&self) -> bool {
        false
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PlacementStrategy {
    #[default]
    Lru,
    Clock,
}

impl PlacementPolicy for PlacementStrategy {
    fn initial_tier(&self, kind: VectorObjectKind) -> BufferTier {
        match kind {
            VectorObjectKind::IndexData
            | VectorObjectKind::Centroid
            | VectorObjectKind::Codebook => BufferTier::HostRam,
            VectorObjectKind::VectorBody
            | VectorObjectKind::PostingList
            | VectorObjectKind::QuantizedCode => BufferTier::Nvme,
        }
    }

    fn should_promote(&self, _chunk: ChunkId, stats: &ChunkStats) -> bool {
        stats.hits >= 2 || stats.misses >= 2
    }

    fn should_evict(&self, _chunk: ChunkId, _pressure: VectorPressure) -> bool {
        true
    }

    fn is_clock(&self) -> bool {
        matches!(self, Self::Clock)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LruPlacement;

impl PlacementPolicy for LruPlacement {
    fn initial_tier(&self, kind: VectorObjectKind) -> BufferTier {
        PlacementStrategy::Lru.initial_tier(kind)
    }

    fn should_promote(&self, chunk: ChunkId, stats: &ChunkStats) -> bool {
        PlacementStrategy::Lru.should_promote(chunk, stats)
    }

    fn should_evict(&self, chunk: ChunkId, pressure: VectorPressure) -> bool {
        PlacementStrategy::Lru.should_evict(chunk, pressure)
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ClockPlacement;

impl PlacementPolicy for ClockPlacement {
    fn initial_tier(&self, kind: VectorObjectKind) -> BufferTier {
        PlacementStrategy::Clock.initial_tier(kind)
    }

    fn should_promote(&self, chunk: ChunkId, stats: &ChunkStats) -> bool {
        PlacementStrategy::Clock.should_promote(chunk, stats)
    }

    fn should_evict(&self, chunk: ChunkId, pressure: VectorPressure) -> bool {
        PlacementStrategy::Clock.should_evict(chunk, pressure)
    }

    fn is_clock(&self) -> bool {
        true
    }
}

#[derive(Debug, Error)]
pub enum TierError {
    #[error("invalid buffer descriptor: {0}")]
    InvalidDescriptor(&'static str),
    #[error("chunk {chunk} is too large: {len} bytes (max {max})")]
    ChunkTooLarge { chunk: ChunkId, len: u64, max: u64 },
    #[error("chunk {chunk} has conflicting descriptors")]
    DescriptorConflict { chunk: ChunkId },
    #[error("stale generation for chunk {chunk}: expected {expected}, got {actual}")]
    StaleGeneration {
        chunk: ChunkId,
        expected: u64,
        actual: u64,
    },
    #[error("chunk {chunk} has a newer pinned generation")]
    GenerationConflict { chunk: ChunkId },
    #[error("chunk {chunk} is not registered")]
    NotFound { chunk: ChunkId },
    #[error("{kind:?} cache budget exceeded: requested {requested}, used {used}, limit {limit}")]
    BudgetExceeded {
        kind: VectorObjectKind,
        requested: u64,
        used: u64,
        limit: u64,
    },
    #[error("pin budget exceeded: requested {requested}, used {used}, limit {limit}")]
    PinnedBudgetExceeded {
        requested: u64,
        used: u64,
        limit: u64,
    },
    #[error("inflight read limit reached: {limit}")]
    InflightReadLimit { limit: usize },
    #[error("device-memory vector IO is not implemented")]
    DeviceMemoryUnsupported,
    #[error("extent IO failed: {0}")]
    Io(#[from] io::Error),
    #[error("vector reader stopped before completion")]
    ReadCancelled,
    #[error("vector directory lookup failed: {0}")]
    Directory(String),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VectorCacheStats {
    pub host_vector_bytes: u64,
    pub host_index_bytes: u64,
    pub pinned_bytes: u64,
    pub resident_chunks: usize,
    pub pinned_chunks: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub promotions: u64,
}
