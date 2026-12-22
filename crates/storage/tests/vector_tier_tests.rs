use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use storage::vector::{ArenaLocation, VectorRef};
use storage::vector_cache::{
    BufferDescriptor, BufferHandle, BufferTier, ClockPlacement, HostVectorCache, LruPlacement,
    PinGuard, PlacementPolicy, TierError, VectorBudget, VectorObjectKind,
};
use storage::vector_tier::{ShardVectorStore, VectorArenaReader, VectorDirectory};

#[derive(Clone, Default)]
struct MockArena {
    locations: Arc<Mutex<HashMap<u64, ArenaLocation>>>,
    data: Arc<Mutex<HashMap<u64, Vec<u8>>>>,
    reads: Arc<AtomicUsize>,
}

impl MockArena {
    fn new(chunks: &[(u64, Vec<u8>)]) -> Self {
        let arena = Self::default();
        for (extent_id, bytes) in chunks {
            let extent_id = *extent_id;
            arena.locations.lock().unwrap().insert(
                extent_id,
                ArenaLocation {
                    arena_id: 0,
                    slot: extent_id as u32,
                    extent_id,
                    offset: 0,
                    len: bytes.len() as u32,
                    generation: 1,
                    reserved: 0,
                    crc32: 0,
                },
            );
            arena.data.lock().unwrap().insert(extent_id, bytes.to_vec());
        }
        arena
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }
}

impl VectorDirectory for MockArena {
    fn locate(&self, vector: VectorRef) -> Result<ArenaLocation, TierError> {
        let location = self
            .locations
            .lock()
            .unwrap()
            .get(&vector.vector_id)
            .copied()
            .ok_or_else(|| TierError::Directory(format!("missing vector {}", vector.vector_id)))?;
        if location.generation != vector.generation {
            return Err(TierError::StaleGeneration {
                chunk: location.extent_id,
                expected: location.generation,
                actual: vector.generation,
            });
        }
        Ok(location)
    }
}

impl VectorArenaReader for MockArena {
    fn read_extent_sync(&self, extent_id: u64, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let data = self.data.lock().unwrap();
        let bytes = data
            .get(&extent_id)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "missing extent"))?;
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset overflow"))?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflow"))?;
        let slice = bytes
            .get(start..end)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short extent"))?;
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(slice.to_vec())
    }
}

fn descriptor(extent_id: u64, len: u64) -> BufferDescriptor {
    BufferDescriptor {
        tier: BufferTier::Nvme,
        arena_id: 0,
        extent_id,
        offset: 0,
        len,
        alignment: 4096,
        epoch: 7,
        generation: 1,
    }
}

fn budget(
    host_vector_cache_bytes: u64,
    host_index_cache_bytes: u64,
    max_pinned_bytes: u64,
    max_inflight_reads: usize,
    max_chunk_bytes: u64,
) -> VectorBudget {
    VectorBudget {
        host_vector_cache_bytes,
        host_index_cache_bytes,
        max_pinned_bytes,
        max_inflight_reads,
        max_chunk_bytes,
    }
}

fn mock_store(arena: MockArena, budget: VectorBudget) -> ShardVectorStore<MockArena, MockArena> {
    ShardVectorStore::new(arena.clone(), Arc::new(arena), budget, LruPlacement)
}

fn read_now<D, R>(store: &ShardVectorStore<D, R>, descriptor: BufferDescriptor) -> BufferHandle
where
    D: VectorDirectory,
    R: VectorArenaReader,
{
    pollster::block_on(store.read(descriptor).unwrap()).unwrap()
}

fn preload(cache: &HostVectorCache, extent_id: u64, bytes: &[u8]) {
    let descriptor = descriptor(extent_id, bytes.len() as u64);
    cache
        .register(descriptor, VectorObjectKind::VectorBody)
        .unwrap();
    cache
        .insert(descriptor, VectorObjectKind::VectorBody, bytes.to_vec())
        .unwrap();
}

#[test]
fn ram_hit_returns_bytes_without_extent_io() {
    let bytes = b"ram-hit".to_vec();
    let arena = MockArena::new(&[(1, bytes.clone())]);
    let store = mock_store(arena.clone(), budget(1024, 128, 128, 16, 1024));
    preload(store.cache(), 1, &bytes);

    let handle = read_now(&store, descriptor(1, bytes.len() as u64));

    assert_eq!(handle.as_slice(), bytes);
    assert_eq!(handle.pin_guard().chunk_id(), 1);
    assert_eq!(arena.reads(), 0);
    assert_eq!(store.cache().stats().hits, 1);
    assert_eq!(store.cache().stats().pinned_bytes, bytes.len() as u64);
    drop(handle);
    assert_eq!(store.cache().stats().pinned_bytes, 0);
}

#[test]
fn nvme_miss_reads_off_thread_and_promotes_hot_chunk() {
    let bytes = b"nvme-value".to_vec();
    let arena = MockArena::new(&[(1, bytes.clone())]);
    let store = mock_store(arena.clone(), budget(1024, 128, 128, 16, 1024));
    let descriptor = descriptor(1, bytes.len() as u64);

    let cold = read_now(&store, descriptor);
    assert_eq!(cold.as_slice(), bytes);
    drop(cold);
    assert_eq!(arena.reads(), 1);
    assert_eq!(store.placement(1), BufferTier::Nvme);

    let warm = read_now(&store, descriptor);
    assert_eq!(warm.as_slice(), bytes);
    drop(warm);
    assert_eq!(arena.reads(), 2);
    assert_eq!(store.placement(1), BufferTier::HostRam);

    let hot = read_now(&store, descriptor);
    assert_eq!(hot.as_slice(), bytes);
    drop(hot);
    assert_eq!(arena.reads(), 2);
    assert_eq!(store.cache().stats().hits, 1);
}

#[test]
fn lru_evicts_the_least_recently_used_chunk() {
    let store = mock_store(MockArena::default(), budget(8, 8, 64, 16, 8));
    preload(store.cache(), 1, b"aaaa");
    preload(store.cache(), 2, b"bbbb");

    drop(read_now(&store, descriptor(1, 4)));
    preload(store.cache(), 3, b"cccc");

    assert_eq!(store.placement(1), BufferTier::HostRam);
    assert_eq!(store.placement(2), BufferTier::Nvme);
    assert_eq!(store.placement(3), BufferTier::HostRam);
    assert_eq!(store.cache().stats().evictions, 1);
}

#[test]
fn pin_prevents_eviction_until_the_guard_is_dropped() {
    let store = mock_store(MockArena::default(), budget(8, 8, 64, 16, 8));
    preload(store.cache(), 1, b"aaaa");
    preload(store.cache(), 2, b"bbbb");

    let pin: PinGuard = store.pin(1).unwrap();
    preload(store.cache(), 3, b"cccc");

    assert_eq!(pin.chunk_id(), 1);
    assert_eq!(store.placement(1), BufferTier::HostRam);
    assert_eq!(store.placement(2), BufferTier::Nvme);
    assert_eq!(store.placement(3), BufferTier::HostRam);

    drop(pin);
    preload(store.cache(), 4, b"dddd");
    assert_eq!(store.placement(1), BufferTier::Nvme);
    assert_eq!(store.placement(3), BufferTier::HostRam);
    assert_eq!(store.placement(4), BufferTier::HostRam);
}

#[test]
fn budget_rejects_oversized_chunks_and_pin_overflow() {
    let store = mock_store(MockArena::default(), budget(64, 64, 4, 16, 4));
    assert!(matches!(
        store.read(descriptor(1, 5)),
        Err(TierError::ChunkTooLarge {
            chunk: 1,
            len: 5,
            max: 4
        })
    ));

    let small_host = HostVectorCache::with_budget(budget(4, 64, 64, 16, 16));
    assert!(matches!(
        small_host.insert(descriptor(1, 8), VectorObjectKind::VectorBody, vec![0; 8],),
        Err(TierError::BudgetExceeded { limit: 4, .. })
    ));

    store
        .cache()
        .register(descriptor(1, 4), VectorObjectKind::VectorBody)
        .unwrap();
    store
        .cache()
        .register(descriptor(2, 4), VectorObjectKind::VectorBody)
        .unwrap();
    let first = store.pin(1).unwrap();
    assert!(matches!(
        store.pin(2),
        Err(TierError::PinnedBudgetExceeded { limit: 4, .. })
    ));
    drop(first);
    assert!(store.pin(2).is_ok());
}

struct BlockingReader {
    started: Mutex<mpsc::Sender<()>>,
    release: Mutex<mpsc::Receiver<()>>,
    reads: AtomicUsize,
}

impl VectorArenaReader for BlockingReader {
    fn read_extent_sync(&self, extent_id: u64, _offset: u64, len: usize) -> io::Result<Vec<u8>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.started.lock().unwrap().send(()).unwrap();
        self.release.lock().unwrap().recv().unwrap();
        Ok(vec![extent_id as u8; len])
    }
}

#[test]
fn async_read_returns_before_io_completion_and_queues_excess_reads() {
    let arena = MockArena::new(&[(1, vec![1; 3]), (2, vec![2; 3])]);
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let reader = Arc::new(BlockingReader {
        started: Mutex::new(started_tx),
        release: Mutex::new(release_rx),
        reads: AtomicUsize::new(0),
    });
    let store = ShardVectorStore::new(
        arena,
        reader.clone(),
        budget(1024, 128, 128, 1, 1024),
        LruPlacement,
    );
    let (returned_tx, returned_rx) = mpsc::channel();

    std::thread::scope(|scope| {
        scope.spawn(|| {
            let future = store.read(descriptor(1, 3)).unwrap();
            returned_tx.send(future).unwrap();
        });

        let future = returned_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("read must return before synchronous extent IO completes");
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert_eq!(store.inflight_reads(), 1);
        let second = store.read(descriptor(2, 3)).unwrap();
        assert_eq!(store.inflight_reads(), 2);

        release_tx.send(()).unwrap();
        let handle = pollster::block_on(future).unwrap();
        assert_eq!(handle.as_slice(), &[1, 1, 1]);
        started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        release_tx.send(()).unwrap();
        let handle = pollster::block_on(second).unwrap();
        assert_eq!(handle.as_slice(), &[2, 2, 2]);
        assert_eq!(reader.reads.load(Ordering::SeqCst), 2);
        assert_eq!(store.inflight_reads(), 0);
    });
}

#[test]
fn clock_grants_a_second_chance_before_eviction() {
    let arena = MockArena::default();
    let store = ShardVectorStore::new(
        arena.clone(),
        Arc::new(arena),
        budget(8, 8, 64, 16, 8),
        ClockPlacement,
    );
    preload(store.cache(), 1, b"aaaa");
    preload(store.cache(), 2, b"bbbb");
    drop(read_now(&store, descriptor(1, 4)));
    drop(read_now(&store, descriptor(2, 4)));

    preload(store.cache(), 3, b"cccc");

    assert_eq!(store.placement(1), BufferTier::HostRam);
    assert_eq!(store.placement(2), BufferTier::Nvme);
    assert_eq!(store.placement(3), BufferTier::HostRam);
    assert_eq!(store.cache().stats().evictions, 1);
}

#[test]
fn centroids_and_codebooks_are_mandatory_pins() {
    assert_eq!(
        LruPlacement.initial_tier(VectorObjectKind::Centroid),
        BufferTier::HostRam
    );
    assert_eq!(
        LruPlacement.initial_tier(VectorObjectKind::Codebook),
        BufferTier::HostRam
    );
    let cache = HostVectorCache::with_budget(budget(8, 8, 8, 16, 8));
    for (chunk, kind) in [
        (1, VectorObjectKind::Centroid),
        (2, VectorObjectKind::Codebook),
    ] {
        let descriptor = descriptor(chunk, 4);
        cache.register(descriptor, kind).unwrap();
        cache.insert(descriptor, kind, vec![0; 4]).unwrap();
    }

    assert_eq!(cache.stats().pinned_bytes, 8);
    assert_eq!(cache.stats().pinned_chunks, 2);
    assert!(matches!(
        cache.insert(descriptor(3, 4), VectorObjectKind::IndexData, vec![0; 4],),
        Err(TierError::BudgetExceeded { .. })
    ));
    assert_eq!(cache.placement(1), BufferTier::HostRam);
    assert_eq!(cache.placement(2), BufferTier::HostRam);
}

#[test]
fn centroid_read_is_promoted_and_mandatory_pin_survives_handle_drop() {
    let arena = MockArena::new(&[(1, b"cent".to_vec())]);
    let store = mock_store(arena.clone(), budget(64, 64, 64, 16, 64));
    let descriptor = descriptor(1, 4);

    let handle = pollster::block_on(
        store
            .read_as(descriptor, VectorObjectKind::Centroid)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(handle.as_slice(), b"cent");
    drop(handle);

    assert_eq!(arena.reads(), 1);
    assert_eq!(store.placement(1), BufferTier::HostRam);
    assert_eq!(store.cache().stats().pinned_bytes, 4);
    assert!(store.cache().is_pinned(1));
}

#[test]
fn prefetch_promotes_registered_chunks_and_deduplicates_them() {
    let arena = MockArena::new(&[(1, b"one".to_vec()), (2, b"two".to_vec())]);
    let store = mock_store(arena.clone(), budget(64, 64, 64, 16, 64));
    store
        .locate(VectorRef {
            vector_id: 1,
            generation: 1,
        })
        .unwrap();
    store
        .locate(VectorRef {
            vector_id: 2,
            generation: 1,
        })
        .unwrap();

    let completed = pollster::block_on(store.prefetch(&[1, 2, 1]).unwrap()).unwrap();

    assert_eq!(completed, 2);
    assert_eq!(arena.reads(), 2);
    assert_eq!(store.placement(1), BufferTier::HostRam);
    assert_eq!(store.placement(2), BufferTier::HostRam);
    assert_eq!(store.cache().stats().pinned_bytes, 0);
}

#[test]
fn chunk_cache_generation_is_extent_scoped_not_vector_scoped() {
    let arena = MockArena::new(&[(1, b"aaaa".to_vec())]);
    arena.locations.lock().unwrap().insert(
        2,
        ArenaLocation {
            arena_id: 0,
            slot: 1,
            extent_id: 1,
            offset: 4,
            len: 4,
            generation: 2,
            reserved: 0,
            crc32: 0,
        },
    );
    let store = mock_store(arena, budget(64, 64, 64, 4, 64));
    let first = store
        .locate(VectorRef {
            vector_id: 1,
            generation: 1,
        })
        .unwrap();
    let second = store
        .locate(VectorRef {
            vector_id: 2,
            generation: 2,
        })
        .unwrap();
    let first_descriptor = store.chunk_descriptor(first, 1);
    let second_descriptor = store.chunk_descriptor(second, 2);
    assert_eq!(first_descriptor, second_descriptor);
    assert_eq!(read_now(&store, first_descriptor).as_slice(), b"aaaa");
}

#[test]
fn direct_arena_recreate_does_not_reuse_shared_cache_bytes() {
    use storage::vector::{ArenaKey, DTYPE_F32, LAYOUT_ID_CODE, VectorMeta};
    use storage::vector_arena::VectorArena;
    use storage::wal::WalMode;

    let directory = tempfile::tempdir().unwrap();
    let key = ArenaKey {
        scope: "incarnation".to_owned(),
        layout_id: LAYOUT_ID_CODE,
        dim: 2,
        dtype: DTYPE_F32,
    };
    let cache = HostVectorCache::with_budget(budget(
        8 * 1024 * 1024,
        0,
        8 * 1024 * 1024,
        4,
        8 * 1024 * 1024,
    ));
    let reference = VectorRef {
        vector_id: 42,
        generation: 1,
    };
    let mut arena = VectorArena::open(directory.path(), key.clone(), WalMode::Off).unwrap();
    arena.put(42, 1, &VectorMeta::new(2), &[1.0, 0.0]).unwrap();
    drop(arena);
    let arena = Arc::new(VectorArena::open(directory.path(), key.clone(), WalMode::Off).unwrap());
    let store = ShardVectorStore::new_with_cache(arena.clone(), arena, cache.clone());
    let located = store.locate(reference).unwrap();
    let descriptor = store.chunk_descriptor(located, 0);
    read_now(&store, descriptor);
    read_now(&store, descriptor);
    drop(store);

    let mut arena = VectorArena::open(directory.path(), key, WalMode::Off).unwrap();
    arena.put(42, 1, &VectorMeta::new(2), &[9.0, 9.0]).unwrap();
    let arena = Arc::new(arena);
    let store = ShardVectorStore::new_with_cache(arena.clone(), arena, cache);
    let located = store.locate(reference).unwrap();
    let descriptor = store.chunk_descriptor(located, 0);
    let handle = read_now(&store, descriptor);
    let start = located.offset as usize;
    let end = start + located.len as usize;
    let expected: Vec<u8> = [9.0f32, 9.0]
        .into_iter()
        .flat_map(f32::to_le_bytes)
        .collect();
    assert_eq!(&handle.as_slice()[start..end], expected.as_slice());
}

#[test]
fn real_arena_chunk_read_uses_synchronous_extent_io() {
    use storage::vector::{ArenaKey, DTYPE_F32, LAYOUT_ID_CODE, VectorMeta};
    use storage::vector_arena::VectorArena;
    use storage::wal::WalMode;

    let directory = tempfile::tempdir().unwrap();
    let key = ArenaKey {
        scope: "tier-test".to_owned(),
        layout_id: LAYOUT_ID_CODE,
        dim: 2,
        dtype: DTYPE_F32,
    };
    let mut arena = VectorArena::open(directory.path(), key, WalMode::Off).unwrap();
    let location = arena.put(42, 1, &VectorMeta::new(2), &[1.0, 2.0]).unwrap();
    let epoch = arena.manifest().epoch;
    let arena = Arc::new(arena);
    let store = ShardVectorStore::new(
        arena.clone(),
        arena,
        budget(
            8 * 1024 * 1024,
            8 * 1024 * 1024,
            8 * 1024 * 1024,
            4,
            8 * 1024 * 1024,
        ),
        LruPlacement,
    );

    let located = store
        .locate(VectorRef {
            vector_id: 42,
            generation: 1,
        })
        .unwrap();
    assert_eq!(located, location);
    let descriptor = store.chunk_descriptor(located, epoch);
    let handle = read_now(&store, descriptor);

    let start = location.offset as usize;
    let end = start + location.len as usize;
    let expected: Vec<u8> = [1.0f32, 2.0f32]
        .into_iter()
        .flat_map(f32::to_le_bytes)
        .collect();
    assert_eq!(&handle.as_slice()[start..end], expected.as_slice());
    assert_eq!(handle.pin_guard().chunk_id(), descriptor.chunk_id());
}

#[test]
fn stale_generation_cannot_replace_a_pinned_chunk() {
    let store = mock_store(MockArena::default(), budget(64, 64, 64, 16, 64));
    store
        .cache()
        .register(descriptor(1, 4), VectorObjectKind::VectorBody)
        .unwrap();
    let _pin = store.pin(1).unwrap();
    let mut stale = descriptor(1, 4);
    stale.generation = 2;

    assert!(matches!(
        store.read(stale),
        Err(TierError::GenerationConflict { chunk: 1 })
    ));
}
