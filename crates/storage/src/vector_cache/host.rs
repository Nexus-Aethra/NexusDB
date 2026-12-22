use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::vector::ChunkId;

use super::handles::PinGuard;
use super::state::{CacheState, ChunkState};
use super::types::{
    BufferDescriptor, BufferTier, ChunkStats, LruPlacement, PlacementPolicy, TierError,
    VectorBudget, VectorCacheStats, VectorObjectKind, VectorPressure,
};

/// Thread-safe, per-shard Host RAM cache.
#[derive(Clone)]
pub struct HostVectorCache {
    pub(super) inner: Arc<Mutex<CacheState>>,
    pub(super) budget: VectorBudget,
    pub(super) policy: Arc<dyn PlacementPolicy + Send + Sync>,
}

impl HostVectorCache {
    pub fn new<P: PlacementPolicy + 'static>(budget: VectorBudget, policy: P) -> Self {
        Self {
            inner: Arc::new(Mutex::new(CacheState {
                chunks: HashMap::new(),
                order: VecDeque::new(),
                clock_hand: 0,
                host_vector_bytes: 0,
                host_index_bytes: 0,
                pinned_bytes: 0,
                pin_limit: budget.max_pinned_bytes,
                hits: 0,
                misses: 0,
                evictions: 0,
                promotions: 0,
            })),
            budget,
            policy: Arc::new(policy),
        }
    }

    pub fn with_budget(budget: VectorBudget) -> Self {
        Self::new(budget, LruPlacement)
    }

    pub fn budget(&self) -> VectorBudget {
        self.budget
    }

    pub fn initial_tier(&self, kind: VectorObjectKind) -> BufferTier {
        self.policy.initial_tier(kind)
    }

    pub(super) fn lock(&self) -> MutexGuard<'_, CacheState> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn validate_descriptor(
        &self,
        descriptor: BufferDescriptor,
    ) -> Result<(), TierError> {
        if descriptor.len == 0 {
            return Err(TierError::InvalidDescriptor("zero length"));
        }
        if descriptor.len > self.budget.max_chunk_bytes {
            return Err(TierError::ChunkTooLarge {
                chunk: descriptor.chunk_id(),
                len: descriptor.len,
                max: self.budget.max_chunk_bytes,
            });
        }
        if descriptor.alignment == 0 || !descriptor.alignment.is_power_of_two() {
            return Err(TierError::InvalidDescriptor(
                "alignment must be a power of two",
            ));
        }
        if descriptor.offset.checked_add(descriptor.len).is_none() {
            return Err(TierError::InvalidDescriptor("extent range overflow"));
        }
        Ok(())
    }

    /// Registers immutable chunk metadata. Mandatory-pin object classes are
    /// pinned here and remain pinned for the lifetime of the cache.
    pub fn register(
        &self,
        descriptor: BufferDescriptor,
        kind: VectorObjectKind,
    ) -> Result<(), TierError> {
        self.validate_descriptor(descriptor)?;
        let chunk = descriptor.chunk_id();
        let mut state = self.lock();

        if let Some(existing) = state.chunks.get(&chunk) {
            if existing.descriptor == descriptor && existing.kind == kind {
                if kind.requires_pin() && !existing.mandatory_pin {
                    state.check_pin_budget(descriptor.len)?;
                    let existing = state
                        .chunks
                        .get_mut(&chunk)
                        .expect("registered chunk exists");
                    existing.mandatory_pin = true;
                    state.pinned_bytes += descriptor.len;
                }
                return Ok(());
            }
            if existing.descriptor.generation > descriptor.generation {
                return Err(TierError::StaleGeneration {
                    chunk,
                    expected: existing.descriptor.generation,
                    actual: descriptor.generation,
                });
            }
            if existing.is_pinned() {
                return Err(TierError::GenerationConflict { chunk });
            }
        }

        if kind.requires_pin() {
            state.check_pin_budget(descriptor.len)?;
        }
        if state.chunks.contains_key(&chunk) {
            state.remove_resident(chunk);
        }
        state.chunks.insert(
            chunk,
            ChunkState {
                descriptor,
                kind,
                bytes: None,
                referenced: false,
                pins: 0,
                mandatory_pin: kind.requires_pin(),
                hits: 0,
                misses: 0,
            },
        );
        if kind.requires_pin() {
            state.pinned_bytes += descriptor.len;
        }
        Ok(())
    }

    pub fn descriptor(&self, chunk: ChunkId) -> Option<BufferDescriptor> {
        self.lock().chunks.get(&chunk).map(|entry| entry.descriptor)
    }

    pub fn kind(&self, chunk: ChunkId) -> Option<VectorObjectKind> {
        self.lock().chunks.get(&chunk).map(|entry| entry.kind)
    }

    pub fn is_current(&self, descriptor: BufferDescriptor) -> bool {
        self.lock()
            .chunks
            .get(&descriptor.chunk_id())
            .is_some_and(|entry| entry.descriptor == descriptor)
    }

    /// Allows arena GC/compaction to refuse reclaiming a pinned extent.
    pub fn is_pinned(&self, chunk: ChunkId) -> bool {
        self.lock()
            .chunks
            .get(&chunk)
            .is_some_and(ChunkState::is_pinned)
    }

    pub fn placement(&self, chunk: ChunkId) -> BufferTier {
        if self
            .lock()
            .chunks
            .get(&chunk)
            .is_some_and(|entry| entry.bytes.is_some())
        {
            BufferTier::HostRam
        } else {
            BufferTier::Nvme
        }
    }

    pub fn pressure(&self) -> VectorPressure {
        self.lock().pressure(&self.budget)
    }

    pub fn stats(&self) -> VectorCacheStats {
        let state = self.lock();
        VectorCacheStats {
            host_vector_bytes: state.host_vector_bytes,
            host_index_bytes: state.host_index_bytes,
            pinned_bytes: state.pinned_bytes,
            resident_chunks: state
                .chunks
                .values()
                .filter(|entry| entry.bytes.is_some())
                .count(),
            pinned_chunks: state
                .chunks
                .values()
                .filter(|entry| entry.is_pinned())
                .count(),
            hits: state.hits,
            misses: state.misses,
            evictions: state.evictions,
            promotions: state.promotions,
        }
    }

    pub fn chunk_stats(&self, chunk: ChunkId) -> Option<ChunkStats> {
        self.lock()
            .chunks
            .get(&chunk)
            .map(ChunkState::placement_stats)
    }

    pub(crate) fn should_promote(&self, chunk: ChunkId) -> bool {
        let state = self.lock();
        state
            .chunks
            .get(&chunk)
            .is_some_and(|entry| self.policy.should_promote(chunk, &entry.placement_stats()))
    }

    pub fn pin(&self, chunk: ChunkId) -> Result<PinGuard, TierError> {
        let mut state = self.lock();
        let (len, first_pin) = state
            .chunks
            .get(&chunk)
            .map(|entry| {
                (
                    entry.descriptor.len,
                    entry.pins == 0 && !entry.mandatory_pin,
                )
            })
            .ok_or(TierError::NotFound { chunk })?;
        if first_pin {
            state.check_pin_budget(len)?;
            state.pinned_bytes += len;
        }
        state
            .chunks
            .get_mut(&chunk)
            .expect("pinned chunk exists")
            .pins += 1;
        drop(state);
        Ok(PinGuard {
            cache: self.clone(),
            chunk,
        })
    }

    pub(super) fn unpin(&self, chunk: ChunkId) {
        let mut state = self.lock();
        let Some(entry) = state.chunks.get_mut(&chunk) else {
            return;
        };
        if entry.pins == 0 {
            return;
        }
        entry.pins -= 1;
        let release = entry.pins == 0 && !entry.mandatory_pin;
        let len = entry.descriptor.len;
        let _ = entry;
        if release {
            state.pinned_bytes = state.pinned_bytes.saturating_sub(len);
        }
    }

    pub(super) fn host_limit(&self, kind: VectorObjectKind) -> u64 {
        if kind.uses_index_budget() {
            self.budget.host_index_cache_bytes
        } else {
            self.budget.host_vector_cache_bytes
        }
    }
}
