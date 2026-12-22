use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::task::Waker;

use crate::vector::{ArenaLocation, VectorRef};
use crate::vector_cache::{
    BufferDescriptor, BufferHandle, BufferTier, ChunkId, CommitEpoch, HostVectorCache, PinGuard,
    PlacementPolicy, TierError, VectorBudget, VectorObjectKind, VectorPressure,
};

use super::handles::{PrefetchHandle, VectorRead};
use super::reader::{InflightPermit, ReaderJob, ReaderPool};
use super::traits::{TieredVectorStore, VectorArenaReader, VectorDirectory};

/// Per-shard tier implementation.
#[derive(Clone)]
pub struct ShardVectorStore<D, R> {
    directory: D,
    reader_pool: ReaderPool<R>,
    cache: HostVectorCache,
    inflight: Arc<Mutex<usize>>,
}

impl<D, R> ShardVectorStore<D, R>
where
    D: VectorDirectory,
    R: VectorArenaReader,
{
    pub fn new<P: PlacementPolicy + 'static>(
        directory: D,
        reader: Arc<R>,
        budget: VectorBudget,
        policy: P,
    ) -> Self {
        Self::new_with_cache(directory, reader, HostVectorCache::new(budget, policy))
    }

    /// Creates a scope store while sharing one bounded cache across all scopes
    /// on the shard.
    pub fn new_with_cache(directory: D, reader: Arc<R>, cache: HostVectorCache) -> Self {
        let reader_pool = ReaderPool::new(reader, cache.budget().max_inflight_reads);
        Self {
            directory,
            reader_pool,
            cache,
            inflight: Arc::new(Mutex::new(0)),
        }
    }

    pub fn cache(&self) -> &HostVectorCache {
        &self.cache
    }

    pub fn cache_namespace(&self) -> u64 {
        self.directory.cache_namespace()
    }

    pub fn pressure(&self) -> VectorPressure {
        self.cache.pressure()
    }

    pub fn inflight_reads(&self) -> usize {
        *self
            .inflight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Builds a descriptor for an explicit arena range. Use `chunk_descriptor`
    /// when populating the chunk cache from `locate`.
    pub fn descriptor_for(location: ArenaLocation, epoch: CommitEpoch) -> BufferDescriptor {
        Self::descriptor_for_with_alignment(location, epoch, 4096)
    }

    pub fn descriptor_for_with_alignment(
        location: ArenaLocation,
        epoch: CommitEpoch,
        alignment: usize,
    ) -> BufferDescriptor {
        BufferDescriptor {
            tier: BufferTier::Nvme,
            arena_id: location.arena_id,
            extent_id: location.extent_id,
            offset: location.offset,
            len: u64::from(location.len),
            alignment,
            epoch,
            generation: location.generation,
        }
    }

    /// v1 uses one cache chunk per extent, so promotion reads the complete
    /// committed extent rather than a single vector slot.
    pub fn chunk_descriptor(
        &self,
        location: ArenaLocation,
        _epoch: CommitEpoch,
    ) -> BufferDescriptor {
        let len = self
            .directory
            .extent_len(location.extent_id)
            .unwrap_or(u64::from(location.len));
        BufferDescriptor {
            tier: BufferTier::Nvme,
            arena_id: self.directory.cache_namespace(),
            extent_id: location.extent_id,
            offset: 0,
            len,
            alignment: 4096,
            // Extents are immutable and extent ids are never reused. Vector
            // generation must not invalidate unrelated slots in the same extent.
            epoch: location.extent_id,
            generation: location.extent_id,
        }
    }
}

impl<D, R> ShardVectorStore<D, R>
where
    D: VectorDirectory,
    R: VectorArenaReader,
{
    pub fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, TierError> {
        let location = self.directory.locate(vector)?;
        if location.generation != vector.generation {
            return Err(TierError::StaleGeneration {
                chunk: location.extent_id,
                expected: location.generation,
                actual: vector.generation,
            });
        }
        let epoch = self.directory.epoch(vector).unwrap_or(0);
        let descriptor = self.chunk_descriptor(location, epoch);
        self.cache
            .register(descriptor, VectorObjectKind::VectorBody)?;
        Ok(location)
    }

    pub fn read(&self, descriptor: BufferDescriptor) -> Result<VectorRead, TierError> {
        self.read_inner(descriptor, VectorObjectKind::VectorBody, false)
    }

    /// Reads an index object using the index cache budget and pin policy.
    pub fn read_as(
        &self,
        descriptor: BufferDescriptor,
        kind: VectorObjectKind,
    ) -> Result<VectorRead, TierError> {
        self.read_inner(descriptor, kind, false)
    }

    fn read_registered(
        &self,
        chunk: ChunkId,
        force_promote: bool,
    ) -> Result<VectorRead, TierError> {
        let descriptor = self
            .cache
            .descriptor(chunk)
            .ok_or(TierError::NotFound { chunk })?;
        let kind = self
            .cache
            .kind(chunk)
            .ok_or(TierError::NotFound { chunk })?;
        self.read_inner(descriptor, kind, force_promote)
    }

    fn read_inner(
        &self,
        descriptor: BufferDescriptor,
        kind: VectorObjectKind,
        force_promote: bool,
    ) -> Result<VectorRead, TierError> {
        if descriptor.tier == BufferTier::DeviceMemory {
            return Err(TierError::DeviceMemoryUnsupported);
        }
        self.cache.register(descriptor, kind)?;

        if let Some((bytes, pin)) = self.cache.lookup_and_pin(descriptor)? {
            return Ok(VectorRead::ready(Ok(BufferHandle::new(
                bytes, descriptor, pin,
            ))));
        }

        // Pin before submission so eviction and extent reclamation cannot race
        // the read. The guard travels with the completion and is dropped if
        // the future is cancelled or the IO fails.
        let pin = self.cache.pin(descriptor.chunk_id())?;
        let permit = self.acquire_inflight()?;
        let cache = self.cache.clone();
        let (sender, receiver) = std::sync::mpsc::channel();
        let wake_slot = Arc::new(Mutex::new(None::<Waker>));

        self.reader_pool.submit(ReaderJob {
            cache,
            descriptor,
            kind,
            force_promote,
            pin,
            permit,
            completion: sender,
            wake_slot: wake_slot.clone(),
        })?;

        Ok(VectorRead::pending(receiver, wake_slot))
    }

    pub fn pin(&self, chunk: ChunkId) -> Result<PinGuard, TierError> {
        self.cache.pin(chunk)
    }

    pub fn prefetch(&self, chunks: &[ChunkId]) -> Result<PrefetchHandle, TierError> {
        let mut seen = HashSet::new();
        let mut reads = Vec::new();
        for &chunk in chunks {
            if !seen.insert(chunk) || self.cache.placement(chunk) == BufferTier::HostRam {
                continue;
            }
            reads.push(Some(self.read_registered(chunk, true)?));
        }
        Ok(PrefetchHandle {
            reads,
            completed: 0,
        })
    }

    pub fn placement(&self, chunk: ChunkId) -> BufferTier {
        self.cache.placement(chunk)
    }

    fn acquire_inflight(&self) -> Result<InflightPermit, TierError> {
        // ReaderPool has a fixed worker count. Excess reads are queued rather
        // than rejected, so a burst of cold searches cannot fail just because
        // the configured concurrency watermark is temporarily reached.
        let mut count = self
            .inflight
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *count += 1;
        Ok(InflightPermit(Arc::clone(&self.inflight)))
    }
}

impl<D, R> TieredVectorStore for ShardVectorStore<D, R>
where
    D: VectorDirectory,
    R: VectorArenaReader,
{
    fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, TierError> {
        ShardVectorStore::locate(self, vector)
    }

    fn read(&self, descriptor: BufferDescriptor) -> Result<VectorRead, TierError> {
        ShardVectorStore::read(self, descriptor)
    }

    fn pin(&self, chunk: ChunkId) -> Result<PinGuard, TierError> {
        ShardVectorStore::pin(self, chunk)
    }

    fn prefetch(&self, chunks: &[ChunkId]) -> Result<PrefetchHandle, TierError> {
        ShardVectorStore::prefetch(self, chunks)
    }

    fn placement(&self, chunk: ChunkId) -> BufferTier {
        ShardVectorStore::placement(self, chunk)
    }
}
