//! Bounded Host RAM cache and shared vector-tier contracts.
//!
//! The cache is per shard. Resident bytes, pins and replacement metadata are
//! protected by one mutex; extent IO is deliberately not performed while that
//! mutex is held. A `PinGuard` is the only way to release an ordinary pin and
//! dropping a `BufferHandle` therefore releases its pin exactly once.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::io;
use std::ops::Deref;
use std::sync::{Arc, Mutex, MutexGuard};

use thiserror::Error;

pub use crate::vector::{ChunkId, ExtentId};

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

    const fn uses_index_budget(self) -> bool {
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

struct ChunkState {
    descriptor: BufferDescriptor,
    kind: VectorObjectKind,
    bytes: Option<Arc<[u8]>>,
    referenced: bool,
    pins: usize,
    mandatory_pin: bool,
    hits: u64,
    misses: u64,
}

impl ChunkState {
    fn is_pinned(&self) -> bool {
        self.mandatory_pin || self.pins != 0
    }

    fn placement_stats(&self) -> ChunkStats {
        ChunkStats {
            hits: self.hits,
            misses: self.misses,
            resident: self.bytes.is_some(),
            pinned: self.is_pinned(),
            mandatory_pin: self.mandatory_pin,
            kind: self.kind,
        }
    }
}

struct CacheState {
    chunks: HashMap<ChunkId, ChunkState>,
    /// Clock ring for Clock and least-recent-first queue for LRU.
    order: VecDeque<ChunkId>,
    clock_hand: usize,
    host_vector_bytes: u64,
    host_index_bytes: u64,
    pinned_bytes: u64,
    pin_limit: u64,
    hits: u64,
    misses: u64,
    evictions: u64,
    promotions: u64,
}

/// RAII pin. It is intentionally not `Clone`.
pub struct PinGuard {
    cache: HostVectorCache,
    chunk: ChunkId,
}

impl PinGuard {
    pub fn chunk_id(&self) -> ChunkId {
        self.chunk
    }

    pub fn len(&self) -> u64 {
        self.cache
            .lock()
            .chunks
            .get(&self.chunk)
            .map_or(0, |entry| entry.descriptor.len)
    }

    /// Returns true when the pinned chunk is no longer resident.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        self.cache.unpin(self.chunk);
    }
}

impl fmt::Debug for PinGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PinGuard")
            .field("chunk", &self.chunk)
            .finish_non_exhaustive()
    }
}

type PinnedBuffer = (Arc<[u8]>, PinGuard);

/// Owned immutable bytes plus the pin that keeps their chunk resident.
pub struct BufferHandle {
    bytes: Arc<[u8]>,
    descriptor: BufferDescriptor,
    pin: PinGuard,
}

impl BufferHandle {
    pub(crate) fn new(bytes: Arc<[u8]>, descriptor: BufferDescriptor, pin: PinGuard) -> Self {
        Self {
            bytes,
            descriptor,
            pin,
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub fn descriptor(&self) -> BufferDescriptor {
        self.descriptor
    }

    pub fn chunk_id(&self) -> ChunkId {
        self.descriptor.chunk_id()
    }

    pub fn pin_guard(&self) -> &PinGuard {
        &self.pin
    }
}

impl Deref for BufferHandle {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.bytes
    }
}

impl fmt::Debug for BufferHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BufferHandle")
            .field("descriptor", &self.descriptor)
            .field("len", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

/// Thread-safe, per-shard Host RAM cache.
#[derive(Clone)]
pub struct HostVectorCache {
    inner: Arc<Mutex<CacheState>>,
    budget: VectorBudget,
    policy: Arc<dyn PlacementPolicy + Send + Sync>,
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

    fn lock(&self) -> MutexGuard<'_, CacheState> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn validate_descriptor(&self, descriptor: BufferDescriptor) -> Result<(), TierError> {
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

    /// Atomically finds a RAM hit and acquires its pin, closing the race in
    /// which another thread could evict the chunk between lookup and pin.
    pub(crate) fn lookup_and_pin(
        &self,
        descriptor: BufferDescriptor,
    ) -> Result<Option<PinnedBuffer>, TierError> {
        let chunk = descriptor.chunk_id();
        let mut state = self.lock();
        let (bytes, first_pin, len) = {
            let Some(entry) = state.chunks.get_mut(&chunk) else {
                state.misses += 1;
                return Ok(None);
            };
            if entry.descriptor.generation != descriptor.generation {
                return Err(TierError::StaleGeneration {
                    chunk,
                    expected: entry.descriptor.generation,
                    actual: descriptor.generation,
                });
            }
            if entry.descriptor.epoch != descriptor.epoch {
                return Err(TierError::DescriptorConflict { chunk });
            }
            let Some(bytes) = entry.bytes.as_ref().cloned() else {
                entry.misses += 1;
                state.misses += 1;
                return Ok(None);
            };
            entry.hits += 1;
            entry.referenced = true;
            (
                bytes,
                entry.pins == 0 && !entry.mandatory_pin,
                entry.descriptor.len,
            )
        };

        state.hits += 1;
        if first_pin {
            state.check_pin_budget(len)?;
            state.pinned_bytes += len;
        }
        state.chunks.get_mut(&chunk).expect("RAM hit exists").pins += 1;
        if !self.policy.is_clock()
            && let Some(position) = state.order.iter().position(|candidate| *candidate == chunk)
        {
            state.order.remove(position);
            state.order.push_back(chunk);
        }
        drop(state);
        Ok(Some((
            bytes,
            PinGuard {
                cache: self.clone(),
                chunk,
            },
        )))
    }

    /// Inserts already-read bytes, evicting only unpinned chunks.
    pub fn insert<B: Into<Arc<[u8]>>>(
        &self,
        descriptor: BufferDescriptor,
        kind: VectorObjectKind,
        bytes: B,
    ) -> Result<Arc<[u8]>, TierError> {
        self.validate_descriptor(descriptor)?;
        let bytes = bytes.into();
        if bytes.len() != descriptor.len as usize {
            return Err(TierError::InvalidDescriptor(
                "buffer length does not match descriptor",
            ));
        }
        let chunk = descriptor.chunk_id();
        let mut state = self.lock();

        let same_entry = state
            .chunks
            .get(&chunk)
            .is_some_and(|existing| existing.descriptor == descriptor && existing.kind == kind);
        if same_entry {
            if let Some(cached) = state
                .chunks
                .get(&chunk)
                .and_then(|entry| entry.bytes.as_ref())
            {
                return Ok(cached.clone());
            }
        } else if let Some(existing) = state.chunks.get(&chunk) {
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

        let limit = self.host_limit(kind);
        if descriptor.len > limit {
            return Err(TierError::BudgetExceeded {
                kind,
                requested: descriptor.len,
                used: 0,
                limit,
            });
        }

        let (pins, mandatory_pin, hits, misses) = if same_entry {
            let existing = state.chunks.get(&chunk).expect("same chunk exists");
            (
                existing.pins,
                existing.mandatory_pin,
                existing.hits,
                existing.misses,
            )
        } else {
            (0, false, 0, 0)
        };
        let add_mandatory_pin = kind.requires_pin() && !mandatory_pin;
        if add_mandatory_pin {
            state.check_pin_budget(descriptor.len)?;
        }

        if state.chunks.contains_key(&chunk) {
            state.remove_resident(chunk);
        }
        while state.host_bytes(kind).saturating_add(descriptor.len) > limit {
            if !state.evict_one(self.policy.as_ref(), &self.budget) {
                return Err(TierError::BudgetExceeded {
                    kind,
                    requested: descriptor.len,
                    used: state.host_bytes(kind),
                    limit,
                });
            }
        }

        state.chunks.insert(
            chunk,
            ChunkState {
                descriptor,
                kind,
                bytes: Some(bytes.clone()),
                referenced: false,
                pins,
                mandatory_pin: kind.requires_pin(),
                hits,
                misses,
            },
        );
        state.order.push_back(chunk);
        state.clock_hand = state.order.len().saturating_sub(1);
        *state.host_bytes_mut(kind) += descriptor.len;
        if add_mandatory_pin {
            state.pinned_bytes += descriptor.len;
        }
        state.promotions += 1;
        Ok(bytes)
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

    fn unpin(&self, chunk: ChunkId) {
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

    fn host_limit(&self, kind: VectorObjectKind) -> u64 {
        if kind.uses_index_budget() {
            self.budget.host_index_cache_bytes
        } else {
            self.budget.host_vector_cache_bytes
        }
    }
}

impl CacheState {
    fn pressure(&self, budget: &VectorBudget) -> VectorPressure {
        let total = budget
            .host_vector_cache_bytes
            .saturating_add(budget.host_index_cache_bytes);
        if total == 0 {
            return VectorPressure::Critical;
        }
        let used = self.host_vector_bytes + self.host_index_bytes;
        if used.saturating_mul(100) >= total.saturating_mul(90) {
            VectorPressure::Critical
        } else if used.saturating_mul(100) >= total.saturating_mul(70) {
            VectorPressure::Elevated
        } else {
            VectorPressure::Normal
        }
    }

    fn host_bytes(&self, kind: VectorObjectKind) -> u64 {
        if kind.uses_index_budget() {
            self.host_index_bytes
        } else {
            self.host_vector_bytes
        }
    }

    fn host_bytes_mut(&mut self, kind: VectorObjectKind) -> &mut u64 {
        if kind.uses_index_budget() {
            &mut self.host_index_bytes
        } else {
            &mut self.host_vector_bytes
        }
    }

    fn check_pin_budget(&self, requested: u64) -> Result<(), TierError> {
        if self.pinned_bytes.saturating_add(requested) > self.pin_limit {
            return Err(TierError::PinnedBudgetExceeded {
                requested,
                used: self.pinned_bytes,
                limit: self.pin_limit,
            });
        }
        Ok(())
    }

    fn remove_resident(&mut self, chunk: ChunkId) {
        let (kind, len) = {
            let Some(entry) = self.chunks.get_mut(&chunk) else {
                return;
            };
            let Some(bytes) = entry.bytes.take() else {
                return;
            };
            (entry.kind, bytes.len() as u64)
        };
        let used = self.host_bytes(kind);
        *self.host_bytes_mut(kind) = used.saturating_sub(len);
        self.order.retain(|candidate| *candidate != chunk);
    }

    fn evict_one<P: PlacementPolicy + ?Sized>(
        &mut self,
        policy: &P,
        budget: &VectorBudget,
    ) -> bool {
        if policy.is_clock() {
            self.evict_clock(policy, budget)
        } else {
            self.evict_lru(policy, budget)
        }
    }

    fn can_evict<P: PlacementPolicy + ?Sized>(
        &self,
        chunk: ChunkId,
        policy: &P,
        budget: &VectorBudget,
    ) -> bool {
        self.chunks.get(&chunk).is_some_and(|entry| {
            !entry.is_pinned() && policy.should_evict(chunk, self.pressure(budget))
        })
    }

    fn evict_lru<P: PlacementPolicy + ?Sized>(
        &mut self,
        policy: &P,
        budget: &VectorBudget,
    ) -> bool {
        let position = (0..self.order.len()).find(|position| {
            let chunk = self.order[*position];
            self.can_evict(chunk, policy, budget)
        });
        let Some(position) = position else {
            return false;
        };
        let chunk = self.order.remove(position).expect("victim position exists");
        self.remove_bytes(chunk);
        self.evictions += 1;
        true
    }

    fn evict_clock<P: PlacementPolicy + ?Sized>(
        &mut self,
        policy: &P,
        budget: &VectorBudget,
    ) -> bool {
        // First pass clears reference bits; the second can evict a chunk that
        // received its second chance.
        let attempts = self.order.len().saturating_mul(2);
        for _ in 0..attempts {
            let len = self.order.len();
            if len == 0 {
                return false;
            }
            let position = self.clock_hand % len;
            let chunk = self.order[position];
            let referenced = self
                .chunks
                .get(&chunk)
                .is_some_and(|entry| entry.referenced);
            if referenced {
                if let Some(entry) = self.chunks.get_mut(&chunk) {
                    entry.referenced = false;
                }
                self.clock_hand = (position + 1) % len;
                continue;
            }
            if !self.can_evict(chunk, policy, budget) {
                self.clock_hand = (position + 1) % len;
                continue;
            }
            self.order.remove(position);
            self.remove_bytes(chunk);
            self.clock_hand = if len == 1 { 0 } else { position % (len - 1) };
            self.evictions += 1;
            return true;
        }
        false
    }

    fn remove_bytes(&mut self, chunk: ChunkId) {
        let (kind, len) = {
            let Some(entry) = self.chunks.get_mut(&chunk) else {
                return;
            };
            let Some(bytes) = entry.bytes.take() else {
                return;
            };
            (entry.kind, bytes.len() as u64)
        };
        let used = self.host_bytes(kind);
        *self.host_bytes_mut(kind) = used.saturating_sub(len);
    }
}
