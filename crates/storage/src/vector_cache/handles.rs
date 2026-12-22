use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

use super::host::HostVectorCache;
use crate::vector::ChunkId;

use super::types::BufferDescriptor;

/// RAII pin. It is intentionally not `Clone`.
pub struct PinGuard {
    pub(super) cache: HostVectorCache,
    pub(super) chunk: ChunkId,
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

pub(super) type PinnedBuffer = (Arc<[u8]>, PinGuard);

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
