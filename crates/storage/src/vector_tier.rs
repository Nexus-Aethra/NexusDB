//! Tiered vector lookup and asynchronous extent reads.
//!
//! `VectorArena` remains the canonical NVMe owner. The two narrow traits at
//! the top of this file are the integration boundary: the arena implements
//! `VectorDirectory` for manifest lookup and `VectorArenaReader` by delegating
//! to its synchronous extent reader. Cache misses run that synchronous reader
//! on a worker thread, never on the calling shard thread.

use std::collections::HashSet;
use std::fs::File;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;

use crate::file_at::FileAt;
use crate::vector::{ArenaLocation, VectorRef};
use crate::vector_arena::VectorArena;
use crate::vector_cache::{
    BufferDescriptor, BufferHandle, BufferTier, ChunkId, CommitEpoch, ExtentId, HostVectorCache,
    PinGuard, PlacementPolicy, TierError, VectorBudget, VectorObjectKind, VectorPressure,
};

/// Manifest lookup required by the tier. `VectorArena` can implement this
/// directly over its canonical vector directory.
pub trait VectorDirectory {
    fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, TierError>;

    fn epoch(&self, _vector: VectorRef) -> Option<CommitEpoch> {
        None
    }

    /// Committed extent length used when promoting a whole v1 chunk.
    fn extent_len(&self, _extent_id: ExtentId) -> Option<u64> {
        None
    }

    /// Identity used in cache keys. Arenas recreated after drop must not reuse
    /// resident bytes from a previous incarnation.
    fn cache_namespace(&self) -> u64 {
        0
    }
}

impl VectorDirectory for VectorArena {
    fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, TierError> {
        let location = self
            .locate(vector.vector_id)
            .map_err(|error| TierError::Directory(error.to_string()))?;
        if location.generation != vector.generation {
            return Err(TierError::StaleGeneration {
                chunk: location.extent_id,
                expected: location.generation,
                actual: vector.generation,
            });
        }
        Ok(location)
    }

    fn epoch(&self, _vector: VectorRef) -> Option<CommitEpoch> {
        Some(self.manifest().epoch)
    }

    fn extent_len(&self, extent_id: ExtentId) -> Option<u64> {
        Some(self.manifest().extents.get(&extent_id)?.len)
    }

    fn cache_namespace(&self) -> u64 {
        self.incarnation()
    }
}

impl VectorDirectory for Arc<VectorArena> {
    fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, TierError> {
        <VectorArena as VectorDirectory>::locate(&**self, vector)
    }

    fn epoch(&self, vector: VectorRef) -> Option<CommitEpoch> {
        <VectorArena as VectorDirectory>::epoch(&**self, vector)
    }

    fn extent_len(&self, extent_id: ExtentId) -> Option<u64> {
        <VectorArena as VectorDirectory>::extent_len(&**self, extent_id)
    }

    fn cache_namespace(&self) -> u64 {
        <VectorArena as VectorDirectory>::cache_namespace(&**self)
    }
}

/// Adapter for `VectorArena::read_extent_sync`. Keeping this method synchronous
/// makes the IO boundary explicit; `ShardVectorStore` moves it off-shard.
pub trait VectorArenaReader: Send + Sync + 'static {
    fn read_extent_sync(&self, extent_id: ExtentId, offset: u64, len: usize)
    -> io::Result<Vec<u8>>;
}

impl<R: VectorArenaReader + ?Sized> VectorArenaReader for Arc<R> {
    fn read_extent_sync(
        &self,
        extent_id: ExtentId,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        (**self).read_extent_sync(extent_id, offset, len)
    }
}

impl VectorArenaReader for VectorArena {
    fn read_extent_sync(
        &self,
        extent_id: ExtentId,
        offset: u64,
        len: usize,
    ) -> io::Result<Vec<u8>> {
        let len_u64 = u64::try_from(len)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "extent length overflow"))?;
        let end = offset
            .checked_add(len_u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "extent range overflow"))?;
        let extent =
            self.manifest().extents.get(&extent_id).ok_or_else(|| {
                io::Error::new(io::ErrorKind::NotFound, "extent is not in manifest")
            })?;
        if end > extent.len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "extent range exceeds committed prefix",
            ));
        }

        let file = File::open(self.extent_path(extent_id))?;
        let mut bytes = vec![0u8; len];
        file.read_exact_at(&mut bytes, offset)?;
        Ok(bytes)
    }
}

/// Public tier contract. The concrete `ShardVectorStore` also exposes cache
/// statistics and pressure through inherent methods.
pub trait TieredVectorStore {
    fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, TierError>;

    /// Returns a future. RAM hits are ready immediately; NVMe misses complete
    /// after the worker thread finishes the synchronous extent read.
    fn read(&self, descriptor: BufferDescriptor) -> Result<VectorRead, TierError>;

    fn pin(&self, chunk: ChunkId) -> Result<PinGuard, TierError>;

    fn prefetch(&self, chunks: &[ChunkId]) -> Result<PrefetchHandle, TierError>;

    fn placement(&self, chunk: ChunkId) -> BufferTier;
}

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

fn read_on_worker<R>(
    reader: &R,
    cache: HostVectorCache,
    descriptor: BufferDescriptor,
    kind: VectorObjectKind,
    force_promote: bool,
    pin: PinGuard,
) -> Result<BufferHandle, TierError>
where
    R: VectorArenaReader,
{
    let bytes = reader.read_extent_sync(
        descriptor.extent_id,
        descriptor.offset,
        descriptor.len as usize,
    )?;
    if bytes.len() != descriptor.len as usize {
        return Err(TierError::InvalidDescriptor(
            "extent reader returned the wrong length",
        ));
    }
    if !cache.is_current(descriptor) {
        let expected = cache
            .descriptor(descriptor.chunk_id())
            .map_or(descriptor.generation, |current| current.generation);
        return Err(TierError::StaleGeneration {
            chunk: descriptor.chunk_id(),
            expected,
            actual: descriptor.generation,
        });
    }

    let bytes = Arc::<[u8]>::from(bytes);
    let bytes = if force_promote
        || cache.initial_tier(kind) == BufferTier::HostRam
        || cache.should_promote(descriptor.chunk_id())
    {
        match cache.insert(descriptor, kind, bytes.clone()) {
            Ok(cached) => cached,
            // A full cache must not turn a successful canonical read into an
            // error. The handle owns the bytes and its pin prevents reclamation.
            Err(TierError::BudgetExceeded { .. }) => bytes,
            Err(error) => return Err(error),
        }
    } else {
        bytes
    };
    Ok(BufferHandle::new(bytes, descriptor, pin))
}

struct ReaderJob {
    cache: HostVectorCache,
    descriptor: BufferDescriptor,
    kind: VectorObjectKind,
    force_promote: bool,
    pin: PinGuard,
    permit: InflightPermit,
    completion: std::sync::mpsc::Sender<Result<BufferHandle, TierError>>,
    wake_slot: Arc<Mutex<Option<Waker>>>,
}

#[derive(Clone)]
struct ReaderPool<R> {
    _reader: Arc<R>,
    jobs: std::sync::mpsc::Sender<ReaderJob>,
    receiver: Arc<Mutex<std::sync::mpsc::Receiver<ReaderJob>>>,
    worker_started: Arc<AtomicBool>,
}

impl<R: VectorArenaReader> ReaderPool<R> {
    fn new(reader: Arc<R>, _workers: usize) -> Self {
        let (jobs, receiver) = std::sync::mpsc::channel::<ReaderJob>();
        Self {
            _reader: reader,
            jobs,
            receiver: Arc::new(Mutex::new(receiver)),
            worker_started: Arc::new(AtomicBool::new(false)),
        }
    }

    fn submit(&self, job: ReaderJob) -> Result<(), TierError> {
        self.jobs.send(job).map_err(|_| TierError::ReadCancelled)?;
        if !self.worker_started.swap(true, Ordering::AcqRel) {
            let reader = Arc::clone(&self._reader);
            let receiver = Arc::clone(&self.receiver);
            thread::Builder::new()
                .name("vector-reader".into())
                .spawn(move || reader_worker(reader, receiver))
                .expect("failed to spawn vector reader worker");
        }
        Ok(())
    }
}

fn reader_worker<R: VectorArenaReader>(
    reader: Arc<R>,
    jobs: Arc<Mutex<std::sync::mpsc::Receiver<ReaderJob>>>,
) {
    loop {
        let job = {
            let receiver = jobs.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            match receiver.recv() {
                Ok(job) => job,
                Err(_) => return,
            }
        };
        let ReaderJob {
            cache,
            descriptor,
            kind,
            force_promote,
            pin,
            permit,
            completion,
            wake_slot,
        } = job;
        let result = read_on_worker(&reader, cache, descriptor, kind, force_promote, pin);
        drop(permit);
        let _ = completion.send(result);
        if let Some(waker) = wake_slot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            waker.wake();
        }
    }
}

struct InflightPermit(Arc<Mutex<usize>>);

impl Drop for InflightPermit {
    fn drop(&mut self) {
        let mut count = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *count = count.saturating_sub(1);
    }
}

/// Completion future for one tier read. It contains no shard-thread blocking
/// operations and can be driven by any executor.
pub enum VectorRead {
    Ready(Option<Result<BufferHandle, TierError>>),
    Pending {
        receiver: std::sync::mpsc::Receiver<Result<BufferHandle, TierError>>,
        wake_slot: Arc<Mutex<Option<Waker>>>,
    },
}

impl VectorRead {
    fn ready(result: Result<BufferHandle, TierError>) -> Self {
        Self::Ready(Some(result))
    }

    fn pending(
        receiver: std::sync::mpsc::Receiver<Result<BufferHandle, TierError>>,
        wake_slot: Arc<Mutex<Option<Waker>>>,
    ) -> Self {
        Self::Pending {
            receiver,
            wake_slot,
        }
    }
}

impl Future for VectorRead {
    type Output = Result<BufferHandle, TierError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        match self.get_mut() {
            Self::Ready(result) => {
                Poll::Ready(result.take().unwrap_or(Err(TierError::ReadCancelled)))
            }
            Self::Pending {
                receiver,
                wake_slot,
            } => {
                match receiver.try_recv() {
                    Ok(result) => return Poll::Ready(result),
                    Err(std::sync::mpsc::TryRecvError::Empty) => {}
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        return Poll::Ready(Err(TierError::ReadCancelled));
                    }
                }

                // Register before rechecking the channel so a completion that
                // races this poll cannot be lost.
                let mut slot = wake_slot
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if !slot
                    .as_ref()
                    .is_some_and(|current| current.will_wake(context.waker()))
                {
                    *slot = Some(context.waker().clone());
                }
                drop(slot);
                match receiver.try_recv() {
                    Ok(result) => Poll::Ready(result),
                    Err(std::sync::mpsc::TryRecvError::Empty) => Poll::Pending,
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        Poll::Ready(Err(TierError::ReadCancelled))
                    }
                }
            }
        }
    }
}

/// Future returned by `prefetch`. Successful handles are dropped immediately;
/// promoted bytes remain in the RAM cache.
pub struct PrefetchHandle {
    reads: Vec<Option<VectorRead>>,
    completed: usize,
}

impl PrefetchHandle {
    pub fn completed(&self) -> usize {
        self.completed
    }
}

impl Future for PrefetchHandle {
    type Output = Result<usize, TierError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut pending = false;
        for slot in &mut this.reads {
            if slot.is_none() {
                continue;
            }
            let mut read = std::pin::pin!(slot.as_mut().expect("present read"));
            let polled = read.as_mut().poll(context);
            match polled {
                Poll::Ready(Ok(handle)) => {
                    drop(handle);
                    this.completed += 1;
                    *slot = None;
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => pending = true,
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(Ok(this.completed))
        }
    }
}
