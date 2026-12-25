//! Read-only memory-mapped `.ple` image and its addressing API.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use crate::crc::crc32c;
use crate::error::PleError;
use crate::header::{DATA_OFFSET, HEADER_SIZE, PleHeader};
use crate::layout::RowLayout;
use crate::mmap::MemMap;

/// Options for mapping a `.ple` file.
#[derive(Clone, Copy, Debug)]
pub struct OpenOptions {
    /// Prefault the mapping (`MAP_POPULATE` on Linux plus an explicit touch pass).
    pub populate: bool,
    /// Advise huge pages when supported (best effort).
    pub hugepages: bool,
    /// Try to `mlock` the mapping (best effort; failure is ignored).
    pub lock: bool,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            populate: true,
            hugepages: true,
            lock: false,
        }
    }
}

enum Backing {
    Mmap(MemMap),
    Owned(Box<[u8]>),
}

impl Backing {
    #[inline(always)]
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Mmap(map) => map.as_slice(),
            Self::Owned(bytes) => bytes,
        }
    }
}

/// Immutable, shared, read-only view of a `.ple` image.
///
/// `PleImage` is `Send + Sync`; share it with `Arc<PleImage>` across threads.
/// The hot path (`token`, `layer`, `layer_unchecked`) performs no allocation,
/// no locking and no syscalls.
pub struct PleImage {
    backing: Backing,
    header: PleHeader,
    payload_len: usize,
}

impl PleImage {
    /// Open and validate a `.ple` file, then map it read-only.
    ///
    /// Files must be replaced with an atomic rename (new inode) or unlinked,
    /// never truncated in place: truncating a mapped file can raise SIGBUS on
    /// access. Existing mappings keep reading the old inode after a rename.
    pub fn open(path: impl AsRef<Path>, opts: OpenOptions) -> Result<Self, PleError> {
        let path = path.as_ref();
        let mut file = File::open(path)?;
        let actual = file.metadata()?.len();
        if actual < HEADER_SIZE as u64 {
            return Err(PleError::SizeMismatch {
                expected: HEADER_SIZE as u64,
                actual,
            });
        }
        let mut header_bytes = [0u8; HEADER_SIZE];
        file.read_exact(&mut header_bytes)?;
        let header = PleHeader::decode(&header_bytes)?;
        let expected = header.expected_file_len()?;
        if actual != expected {
            return Err(PleError::SizeMismatch { expected, actual });
        }
        let len =
            usize::try_from(actual).map_err(|_| PleError::SizeMismatch { expected, actual })?;
        let payload_len = header.payload_len() as usize;
        let map = MemMap::map_file(&file, len, opts)?;
        Ok(Self {
            backing: Backing::Mmap(map),
            header,
            payload_len,
        })
    }

    /// Build an image from an in-memory `.ple` byte buffer (copies the buffer).
    pub fn open_bytes(bytes: &[u8]) -> Result<Self, PleError> {
        Self::from_vec(bytes.to_vec())
    }

    /// Build an image from an owned `.ple` byte buffer without copying.
    pub fn from_vec(bytes: Vec<u8>) -> Result<Self, PleError> {
        let header = PleHeader::decode(&bytes)?;
        let expected = header.expected_file_len()?;
        let actual = bytes.len() as u64;
        if actual != expected {
            return Err(PleError::SizeMismatch { expected, actual });
        }
        let payload_len = header.payload_len() as usize;
        Ok(Self {
            backing: Backing::Owned(bytes.into_boxed_slice()),
            header,
            payload_len,
        })
    }

    #[inline(always)]
    pub fn header(&self) -> &PleHeader {
        &self.header
    }

    #[inline(always)]
    pub fn rows(&self) -> u32 {
        self.header.rows
    }

    #[inline(always)]
    pub fn layers(&self) -> u16 {
        self.header.layers
    }

    #[inline(always)]
    pub fn dim(&self) -> u32 {
        self.header.dim()
    }

    #[inline(always)]
    pub fn layer_bytes(&self) -> u32 {
        self.header.layer_bytes
    }

    #[inline(always)]
    pub fn stride(&self) -> u32 {
        self.header.stride
    }

    #[inline(always)]
    pub fn layout(&self) -> RowLayout {
        self.header.layout
    }

    #[inline(always)]
    pub fn vocab(&self) -> u32 {
        self.header.vocab
    }

    #[inline(always)]
    pub fn generation(&self) -> u64 {
        self.header.generation
    }

    #[inline(always)]
    fn data(&self) -> &[u8] {
        &self.backing.bytes()[DATA_OFFSET..]
    }

    /// Return all layers of one token, excluding token-tail padding.
    #[inline(always)]
    pub fn token(&self, token_id: u32) -> Result<&[u8], PleError> {
        if token_id >= self.header.rows {
            return Err(PleError::TokenOutOfRange(token_id, self.header.rows));
        }
        let start = token_id as usize * self.header.stride as usize;
        let end = start + self.payload_len;
        // SAFETY: header validation guarantees data.len() == rows * stride and
        // payload_len <= stride, and token_id < rows was checked above.
        Ok(unsafe { self.data().get_unchecked(start..end) })
    }

    /// Return one layer of one token.
    #[inline(always)]
    pub fn layer(&self, token_id: u32, layer: u16) -> Result<&[u8], PleError> {
        if token_id >= self.header.rows {
            return Err(PleError::TokenOutOfRange(token_id, self.header.rows));
        }
        if layer >= self.header.layers {
            return Err(PleError::LayerOutOfRange(layer, self.header.layers));
        }
        let start = token_id as usize * self.header.stride as usize
            + layer as usize * self.header.layer_bytes as usize;
        let end = start + self.header.layer_bytes as usize;
        // SAFETY: bounds checked above; header validation guarantees the slice
        // stays inside the data region.
        Ok(unsafe { self.data().get_unchecked(start..end) })
    }

    /// Unchecked token access.
    ///
    /// # Safety
    /// `token_id` must be `< self.rows()`.
    #[inline(always)]
    pub unsafe fn token_unchecked(&self, token_id: u32) -> &[u8] {
        let start = token_id as usize * self.header.stride as usize;
        let end = start + self.payload_len;
        unsafe { self.data().get_unchecked(start..end) }
    }

    /// Unchecked layer access.
    ///
    /// # Safety
    /// `token_id` must be `< self.rows()` and `layer` must be `< self.layers()`.
    #[inline(always)]
    pub unsafe fn layer_unchecked(&self, token_id: u32, layer: u16) -> &[u8] {
        let start = token_id as usize * self.header.stride as usize
            + layer as usize * self.header.layer_bytes as usize;
        let end = start + self.header.layer_bytes as usize;
        unsafe { self.data().get_unchecked(start..end) }
    }

    /// Software-prefetch all cache lines of one token row.
    #[inline]
    pub fn prefetch_token(&self, token_id: u32) {
        if token_id >= self.header.rows {
            return;
        }
        let start = token_id as usize * self.header.stride as usize;
        let ptr = unsafe { self.data().as_ptr().add(start) };
        prefetch_range(ptr, self.payload_len);
    }

    /// Software-prefetch several token rows.
    pub fn prefetch_tokens(&self, ids: &[u32]) {
        for &id in ids {
            self.prefetch_token(id);
        }
    }

    /// Touch every mapped page to fault it in; returns the page count.
    pub fn warmup(&self) -> usize {
        match &self.backing {
            Backing::Mmap(map) => map.warmup(),
            Backing::Owned(_) => 0,
        }
    }

    /// Verify the optional data-region CRC32C stored in the header.
    pub fn verify_data_crc(&self) -> Result<(), PleError> {
        let actual = crc32c(self.data());
        if actual != self.header.data_crc32c {
            return Err(PleError::DataCrcMismatch {
                expected: self.header.data_crc32c,
                actual,
            });
        }
        Ok(())
    }

    /// Whether the mapping was successfully locked in memory.
    pub fn is_locked(&self) -> bool {
        match &self.backing {
            Backing::Mmap(map) => map.is_locked(),
            Backing::Owned(_) => false,
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[inline]
fn prefetch_range(ptr: *const u8, len: usize) {
    use core::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
    let mut off = 0usize;
    while off < len {
        unsafe {
            _mm_prefetch(ptr.add(off).cast(), _MM_HINT_T0);
        }
        off += 64;
    }
    if len > 0 {
        unsafe {
            _mm_prefetch(ptr.add(len - 1).cast(), _MM_HINT_T0);
        }
    }
}

#[cfg(not(target_arch = "x86_64"))]
#[inline]
fn prefetch_range(_ptr: *const u8, _len: usize) {}
