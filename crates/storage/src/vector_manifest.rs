//! Canonical VectorArena manifest and fixed-width directory codec.
//!
//! v1 uses one chunk per extent. The manifest body is deliberately private to
//! this module; its header and ArenaLocation encoding follow the binary
//! contract in docs/plans/2026-12-22-vector-tiered-storage.md section 7.2.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::vector::{ArenaKey, ArenaLocation, DTYPE_F32, LAYOUT_ID_CODE};
use crate::wal::crc32;

pub const MANIFEST_MAGIC: u32 = u32::from_le_bytes(*b"NXAM");
pub const MANIFEST_VERSION: u16 = 1;
pub const MANIFEST_HEADER_LEN: usize = 48;
pub const EXTENT_ENTRY_LEN: usize = 24;
pub const LOCATION_LEN: usize = 48;

const MANIFEST_CRC_OFFSET: usize = 40;

/// One persisted extent. `len` is the used prefix; files are preallocated to
/// the arena extent size. `checksum` covers exactly that used prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentEntry {
    pub extent_id: u64,
    pub len: u64,
    pub checksum: u32,
}

/// Complete canonical directory state for one arena.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArenaManifest {
    pub key: ArenaKey,
    pub arena_id: u64,
    pub epoch: u64,
    pub stride: u32,
    pub next_extent_id: u64,
    pub extents: BTreeMap<u64, ExtentEntry>,
    pub vectors: BTreeMap<u64, ArenaLocation>,
    pub tombstones: BTreeMap<u64, u64>,
}

#[derive(Debug, thiserror::Error)]
pub enum ManifestError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("invalid manifest magic: {actual:#010x}")]
    InvalidMagic { actual: u32 },
    #[error("unsupported manifest version: {actual}")]
    UnsupportedVersion { actual: u16 },
    #[error("invalid manifest header length: {actual}")]
    InvalidHeaderLength { actual: u16 },
    #[error("manifest checksum mismatch: stored {stored:#010x}, computed {computed:#010x}")]
    ChecksumMismatch { stored: u32, computed: u32 },
    #[error("manifest is truncated or malformed: {0}")]
    InvalidData(String),
    #[error("manifest arena key does not match the requested key")]
    KeyMismatch,
    #[error("manifest vector count exceeds the u32 extent/page count range")]
    CountOverflow,
    #[error("location is not 48 bytes")]
    InvalidLocationLength { actual: usize },
    #[error("location reserved field must be zero")]
    NonZeroLocationReserved,
    #[error("location checksum mismatch: stored {stored:#010x}, computed {computed:#010x}")]
    LocationChecksumMismatch { stored: u32, computed: u32 },
}

impl ArenaManifest {
    pub fn new(key: ArenaKey, arena_id: u64, stride: u32) -> Self {
        Self {
            key,
            arena_id,
            epoch: 0,
            stride,
            next_extent_id: 1,
            extents: BTreeMap::new(),
            vectors: BTreeMap::new(),
            tombstones: BTreeMap::new(),
        }
    }

    /// Encodes the complete manifest, including its CRC.
    pub fn encode(&self) -> Result<Vec<u8>, ManifestError> {
        let extent_count =
            u32::try_from(self.extents.len()).map_err(|_| ManifestError::CountOverflow)?;
        let vector_count = self.vectors.len() as u64;
        let scope_len = u32::try_from(self.key.scope.len())
            .map_err(|_| ManifestError::InvalidData("scope is too large".into()))?;

        let mut body = Vec::new();
        body.extend_from_slice(&scope_len.to_le_bytes());
        body.extend_from_slice(self.key.scope.as_bytes());
        body.extend_from_slice(&self.key.layout_id.to_le_bytes());
        body.extend_from_slice(&self.key.dim.to_le_bytes());
        body.push(self.key.dtype);
        body.extend_from_slice(&[0u8; 3]);
        body.extend_from_slice(&self.stride.to_le_bytes());
        body.extend_from_slice(&self.next_extent_id.to_le_bytes());

        for extent in self.extents.values() {
            encode_extent(&mut body, *extent);
        }
        for (&vector_id, location) in &self.vectors {
            body.extend_from_slice(&vector_id.to_le_bytes());
            body.extend_from_slice(&encode_location(location));
        }
        body.extend_from_slice(&(self.tombstones.len() as u64).to_le_bytes());
        for (&vector_id, &generation) in &self.tombstones {
            body.extend_from_slice(&vector_id.to_le_bytes());
            body.extend_from_slice(&generation.to_le_bytes());
        }

        let mut out = vec![0u8; MANIFEST_HEADER_LEN];
        out[0..4].copy_from_slice(&MANIFEST_MAGIC.to_le_bytes());
        out[4..6].copy_from_slice(&MANIFEST_VERSION.to_le_bytes());
        out[6..8].copy_from_slice(&(MANIFEST_HEADER_LEN as u16).to_le_bytes());
        out[8..16].copy_from_slice(&self.arena_id.to_le_bytes());
        out[16..24].copy_from_slice(&self.epoch.to_le_bytes());
        // v1 has one chunk per extent.
        out[24..28].copy_from_slice(&extent_count.to_le_bytes());
        out[28..32].copy_from_slice(&extent_count.to_le_bytes());
        out[32..40].copy_from_slice(&vector_count.to_le_bytes());
        out.extend_from_slice(&body);
        let checksum = crc32(&out);
        out[MANIFEST_CRC_OFFSET..MANIFEST_CRC_OFFSET + 4].copy_from_slice(&checksum.to_le_bytes());
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, ManifestError> {
        if bytes.len() < MANIFEST_HEADER_LEN {
            return Err(ManifestError::InvalidData(format!(
                "expected at least {MANIFEST_HEADER_LEN} bytes, got {}",
                bytes.len()
            )));
        }
        let magic = read_u32(bytes, 0);
        if magic != MANIFEST_MAGIC {
            return Err(ManifestError::InvalidMagic { actual: magic });
        }
        let version = read_u16(bytes, 4);
        if version != MANIFEST_VERSION {
            return Err(ManifestError::UnsupportedVersion { actual: version });
        }
        let header_len = read_u16(bytes, 6);
        if header_len as usize != MANIFEST_HEADER_LEN {
            return Err(ManifestError::InvalidHeaderLength { actual: header_len });
        }
        if bytes[44..48].iter().any(|&byte| byte != 0) {
            return Err(ManifestError::InvalidData(
                "manifest reserved field must be zero".into(),
            ));
        }
        let stored_crc = read_u32(bytes, MANIFEST_CRC_OFFSET);
        let mut crc_input = bytes.to_vec();
        crc_input[MANIFEST_CRC_OFFSET..MANIFEST_CRC_OFFSET + 4].fill(0);
        let computed_crc = crc32(&crc_input);
        if stored_crc != computed_crc {
            return Err(ManifestError::ChecksumMismatch {
                stored: stored_crc,
                computed: computed_crc,
            });
        }

        let arena_id = read_u64(bytes, 8);
        let epoch = read_u64(bytes, 16);
        let chunk_count = read_u32(bytes, 24);
        let extent_count = read_u32(bytes, 28);
        let vector_count = read_u64(bytes, 32);
        if chunk_count != extent_count {
            return Err(ManifestError::InvalidData(
                "v1 chunk_count must equal extent_count".into(),
            ));
        }

        let mut cursor = Cursor::new(&bytes[MANIFEST_HEADER_LEN..]);
        let scope_len = cursor.u32()? as usize;
        let scope_bytes = cursor.take(scope_len)?;
        let scope = std::str::from_utf8(scope_bytes)
            .map_err(|_| ManifestError::InvalidData("scope is not UTF-8".into()))?
            .to_owned();
        let layout_id = cursor.u16()?;
        let dim = cursor.u32()?;
        let dtype = cursor.u8()?;
        cursor.take(3)?;
        let stride = cursor.u32()?;
        let next_extent_id = cursor.u64()?;
        let key = ArenaKey {
            scope,
            layout_id,
            dim,
            dtype,
        };
        validate_key_and_stride(&key, stride)?;

        let mut extents = BTreeMap::new();
        for _ in 0..extent_count {
            let extent_id = cursor.u64()?;
            let len = cursor.u64()?;
            let checksum = cursor.u32()?;
            cursor.take(4)?;
            if len == 0
                || extents
                    .insert(
                        extent_id,
                        ExtentEntry {
                            extent_id,
                            len,
                            checksum,
                        },
                    )
                    .is_some()
            {
                return Err(ManifestError::InvalidData(
                    "empty or duplicate extent entry".into(),
                ));
            }
        }

        let mut vectors = BTreeMap::new();
        for _ in 0..vector_count {
            let vector_id = cursor.u64()?;
            let location = decode_location(cursor.take(LOCATION_LEN)?)?;
            validate_location_shape(&key, arena_id, &extents, &location)?;
            if vectors.insert(vector_id, location).is_some() {
                return Err(ManifestError::InvalidData(
                    "duplicate vector directory entry".into(),
                ));
            }
        }

        let tombstone_count = cursor.u64()?;
        let mut tombstones = BTreeMap::new();
        for _ in 0..tombstone_count {
            let vector_id = cursor.u64()?;
            let generation = cursor.u64()?;
            if vectors.contains_key(&vector_id)
                || tombstones.insert(vector_id, generation).is_some()
            {
                return Err(ManifestError::InvalidData(
                    "duplicate or live tombstone entry".into(),
                ));
            }
        }
        if !cursor.is_empty() {
            return Err(ManifestError::InvalidData(
                "trailing bytes after manifest body".into(),
            ));
        }
        if next_extent_id <= extents.keys().next_back().copied().unwrap_or(0) {
            return Err(ManifestError::InvalidData(
                "next_extent_id does not follow the extent table".into(),
            ));
        }

        Ok(Self {
            key,
            arena_id,
            epoch,
            stride,
            next_extent_id,
            extents,
            vectors,
            tombstones,
        })
    }

    pub fn load(path: &Path) -> Result<Self, ManifestError> {
        let bytes = fs::read(path)?;
        Self::decode(&bytes)
    }

    /// Atomically publishes the manifest and fsyncs the containing directory.
    pub fn save(&self, path: &Path) -> Result<(), ManifestError> {
        let bytes = self.encode()?;
        let parent = path
            .parent()
            .ok_or_else(|| ManifestError::InvalidData("manifest path has no parent".into()))?;
        let tmp = parent.join(format!(".manifest.{}.tmp", std::process::id()));
        let result = (|| -> io::Result<()> {
            let mut file = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&tmp, path)?;
            File::open(parent)?.sync_all()?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        result.map_err(ManifestError::Io)
    }
}

/// Returns the contract stride: max(64, dim * 4) rounded up to 64 bytes.
pub fn slot_stride(dim: u32) -> Option<u32> {
    if dim == 0 {
        return None;
    }
    let value_bytes = u64::from(dim).checked_mul(4)?;
    let stride = value_bytes.max(64).div_ceil(64) * 64;
    u32::try_from(stride).ok()
}

pub fn validate_key_and_stride(key: &ArenaKey, stride: u32) -> Result<(), ManifestError> {
    if key.layout_id != LAYOUT_ID_CODE || key.dtype != DTYPE_F32 || key.dim == 0 {
        return Err(ManifestError::InvalidData(
            "unsupported arena schema".into(),
        ));
    }
    if slot_stride(key.dim) != Some(stride) {
        return Err(ManifestError::InvalidData(
            "arena stride does not match its dimension".into(),
        ));
    }
    Ok(())
}

pub fn validate_location_shape(
    key: &ArenaKey,
    arena_id: u64,
    extents: &BTreeMap<u64, ExtentEntry>,
    location: &ArenaLocation,
) -> Result<(), ManifestError> {
    let expected_len = u64::from(key.dim)
        .checked_mul(4)
        .and_then(|value| u32::try_from(value).ok())
        .ok_or_else(|| ManifestError::InvalidData("dimension is too large".into()))?;
    if location.arena_id != arena_id
        || location.len != expected_len
        || !location.offset.is_multiple_of(64)
        || !extents.contains_key(&location.extent_id)
    {
        return Err(ManifestError::InvalidData(
            "location does not match arena schema/extent table".into(),
        ));
    }
    Ok(())
}

pub fn encode_location(location: &ArenaLocation) -> [u8; LOCATION_LEN] {
    let mut out = [0u8; LOCATION_LEN];
    out[0..8].copy_from_slice(&location.arena_id.to_le_bytes());
    out[8..16].copy_from_slice(&location.extent_id.to_le_bytes());
    out[16..24].copy_from_slice(&location.offset.to_le_bytes());
    out[24..28].copy_from_slice(&location.slot.to_le_bytes());
    out[28..32].copy_from_slice(&location.len.to_le_bytes());
    out[32..40].copy_from_slice(&location.generation.to_le_bytes());
    out[40..44].copy_from_slice(&0u32.to_le_bytes());
    let checksum = crc32(&out[..44]);
    out[44..48].copy_from_slice(&checksum.to_le_bytes());
    out
}

pub fn decode_location(bytes: &[u8]) -> Result<ArenaLocation, ManifestError> {
    if bytes.len() != LOCATION_LEN {
        return Err(ManifestError::InvalidLocationLength {
            actual: bytes.len(),
        });
    }
    if read_u32(bytes, 40) != 0 {
        return Err(ManifestError::NonZeroLocationReserved);
    }
    let stored = read_u32(bytes, 44);
    let computed = crc32(&bytes[..44]);
    if stored != computed {
        return Err(ManifestError::LocationChecksumMismatch { stored, computed });
    }
    Ok(ArenaLocation {
        arena_id: read_u64(bytes, 0),
        extent_id: read_u64(bytes, 8),
        offset: read_u64(bytes, 16),
        slot: read_u32(bytes, 24),
        len: read_u32(bytes, 28),
        generation: read_u64(bytes, 32),
        reserved: 0,
        crc32: stored,
    })
}

pub fn manifest_path(arena_dir: &Path) -> PathBuf {
    arena_dir.join("manifest.bin")
}

fn encode_extent(out: &mut Vec<u8>, extent: ExtentEntry) {
    out.extend_from_slice(&extent.extent_id.to_le_bytes());
    out.extend_from_slice(&extent.len.to_le_bytes());
    out.extend_from_slice(&extent.checksum.to_le_bytes());
    out.extend_from_slice(&[0u8; 4]);
}

struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], ManifestError> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|&end| end <= self.bytes.len())
            .ok_or_else(|| ManifestError::InvalidData("body length overruns input".into()))?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, ManifestError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, ManifestError> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }

    fn u32(&mut self) -> Result<u32, ManifestError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64, ManifestError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn is_empty(&self) -> bool {
        self.pos == self.bytes.len()
    }
}

fn read_u16(bytes: &[u8], offset: usize) -> u16 {
    u16::from_le_bytes(bytes[offset..offset + 2].try_into().unwrap())
}

fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap())
}

fn read_u64(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}
