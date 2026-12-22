use std::io;
use std::sync::Arc;

use crate::vector::{ArenaLocation, VectorRef};
use crate::vector_cache::{
    BufferDescriptor, BufferTier, ChunkId, CommitEpoch, ExtentId, PinGuard, TierError,
};

use super::handles::{PrefetchHandle, VectorRead};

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

/// Adapter trait for synchronous extent reads. Keeping this method synchronous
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
