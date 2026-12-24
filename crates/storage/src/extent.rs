//! Raw contiguous extent allocation inside the existing block file system.
//!
//! Vector bodies no longer live in a private directory.  An extent is a
//! contiguous run of 1 MiB chunks inside one ordinary `.block` file, addressed
//! by the same `(file_id, chunk_idx)` coordinates used by the pager.  Extent
//! files use a high file-id range so the page stream allocator never bumps into
//! them, while recovery/scanner still see ordinary block names.

use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::types::{BLOCK_SIZE, CHUNK_SIZE, CHUNKS_PER_BLOCK};

/// Logical file ids at or above this base are reserved for vector extents.
pub const EXTENT_FILE_ID_BASE: u32 = 0x1000_0000;
/// Default extent size: four contiguous 1 MiB chunks = 4 MiB.
pub const EXTENT_CHUNK_COUNT: u8 = 4;
/// Maximum supported extent size in chunks (8 MiB).
pub const EXTENT_MAX_CHUNKS: u8 = 8;
/// Standard page header area at the start of an extent.
pub const EXTENT_HEADER_PAGE: usize = 4096;
/// Payload area starts after the 4 KiB header page.
pub const EXTENT_DATA_OFFSET: usize = EXTENT_HEADER_PAGE;
/// Full byte capacity of the default extent.
pub const EXTENT_BYTES: usize = EXTENT_CHUNK_COUNT as usize * CHUNK_SIZE;

/// Location of one immutable vector extent.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ExtentRef {
    pub extent_id: u64,
    pub file_id: u32,
    pub start_chunk: u8,
    pub chunk_count: u8,
    pub generation: u64,
}

impl ExtentRef {
    pub const SERIALIZED_LEN: usize = 22;

    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.extent_id.to_le_bytes());
        out.extend_from_slice(&self.file_id.to_le_bytes());
        out.push(self.start_chunk);
        out.push(self.chunk_count);
        out.extend_from_slice(&self.generation.to_le_bytes());
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() < Self::SERIALIZED_LEN {
            return None;
        }
        Some(Self {
            extent_id: u64::from_le_bytes(bytes[0..8].try_into().ok()?),
            file_id: u32::from_le_bytes(bytes[8..12].try_into().ok()?),
            start_chunk: bytes[12],
            chunk_count: bytes[13],
            generation: u64::from_le_bytes(bytes[14..22].try_into().ok()?),
        })
    }

    pub fn byte_len(&self) -> usize {
        self.chunk_count as usize * CHUNK_SIZE
    }
}

/// Existing block-file path convention: logical file_id N lives in
/// `{N+1:06}.block`.
pub fn extent_file_path(block_dir: &Path, file_id: u32) -> PathBuf {
    block_dir.join(format!("{:06}.block", file_id + 1))
}

/// File offset of an extent inside its block file.
pub fn extent_file_offset(extent: &ExtentRef) -> u64 {
    extent.start_chunk as u64 * CHUNK_SIZE as u64
}

fn ensure_extent_file(path: &Path) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    let meta = f.metadata()?;
    if meta.len() < BLOCK_SIZE as u64 {
        f.set_len(BLOCK_SIZE as u64)?;
    }
    Ok(f)
}

/// Write an extent's used bytes (header + payload) without zero-padding the
/// unused tail of the run. Decoders honor the header data length, so stale
/// bytes from a reused run beyond that length are ignored.
pub fn write_extent_sync(block_dir: &Path, extent: &ExtentRef, bytes: &[u8]) -> io::Result<()> {
    let expected = extent.byte_len();
    if bytes.len() > expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("extent data {} exceeds run {}", bytes.len(), expected),
        ));
    }
    let path = extent_file_path(block_dir, extent.file_id);
    let file = ensure_extent_file(&path)?;
    file.write_all_at(bytes, extent_file_offset(extent))?;
    file.sync_data()?;
    Ok(())
}

/// Read the complete chunk run of an extent.
pub fn read_extent_sync(block_dir: &Path, extent: &ExtentRef) -> io::Result<Vec<u8>> {
    let path = extent_file_path(block_dir, extent.file_id);
    let file = File::open(path)?;
    let mut bytes = vec![0u8; extent.byte_len()];
    file.read_exact_at(&mut bytes, extent_file_offset(extent))?;
    Ok(bytes)
}

/// Bump allocator for contiguous chunk runs.  Allocation is intentionally
/// append-only; freed runs are owned by their vector table and reused only
/// after the table metadata that released them has been checkpointed.
pub struct ExtentAllocator {
    block_dir: PathBuf,
    next_file: u32,
    next_chunk: u8,
}

impl ExtentAllocator {
    /// Recover the next fresh extent file id from the block directory.
    pub fn open(block_dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(block_dir)?;
        let mut max_file: Option<u32> = None;
        for entry in std::fs::read_dir(block_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                continue;
            };
            let Some(stem) = name.strip_suffix(".block") else {
                continue;
            };
            let Ok(number) = stem.parse::<u32>() else {
                continue;
            };
            let Some(logical) = number.checked_sub(1) else {
                continue;
            };
            if logical >= EXTENT_FILE_ID_BASE {
                max_file = Some(max_file.map_or(logical, |m| m.max(logical)));
            }
        }
        let next_file = max_file.map_or(EXTENT_FILE_ID_BASE, |m| m.saturating_add(1));
        Ok(Self {
            block_dir: block_dir.to_path_buf(),
            next_file,
            next_chunk: 0,
        })
    }

    pub fn block_dir(&self) -> &Path {
        &self.block_dir
    }

    /// Allocate a contiguous run that never crosses a block-file boundary.
    pub fn alloc(&mut self, chunk_count: u8) -> io::Result<ExtentRef> {
        if chunk_count == 0
            || chunk_count > EXTENT_MAX_CHUNKS
            || chunk_count as usize > CHUNKS_PER_BLOCK
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unsupported extent chunk count {chunk_count}"),
            ));
        }
        if (self.next_chunk as usize) + (chunk_count as usize) > CHUNKS_PER_BLOCK {
            self.next_file = self
                .next_file
                .checked_add(1)
                .ok_or_else(|| io::Error::other("extent file id overflow"))?;
            self.next_chunk = 0;
        }
        let file_id = self.next_file;
        let start_chunk = self.next_chunk;
        self.next_chunk += chunk_count;
        if self.next_chunk as usize >= CHUNKS_PER_BLOCK {
            self.next_file = self
                .next_file
                .checked_add(1)
                .ok_or_else(|| io::Error::other("extent file id overflow"))?;
            self.next_chunk = 0;
        }
        let path = extent_file_path(&self.block_dir, file_id);
        let _ = ensure_extent_file(&path)?;
        Ok(ExtentRef {
            extent_id: 0,
            file_id,
            start_chunk,
            chunk_count,
            generation: 0,
        })
    }
}
