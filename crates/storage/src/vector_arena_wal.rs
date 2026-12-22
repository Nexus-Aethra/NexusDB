//! VectorArena write-ahead log.
//!
//! Records use the fixed 32-byte header from the canonical storage contract.
//! `record_len` is the payload length and `crc32` covers the complete record
//! with the CRC field zeroed. A torn tail is truncated during open.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::file_at::FileAt;
use crate::vector::ArenaLocation;
use crate::vector_manifest::{ExtentEntry, decode_location, encode_location};
use crate::wal::{WalMode, crc32};

pub const WAL_MAGIC: u32 = u32::from_le_bytes(*b"NXAW");
pub const WAL_VERSION: u16 = 1;
pub const WAL_HEADER_LEN: usize = 32;

pub const RECORD_PUT: u16 = 1;
pub const RECORD_DELETE: u16 = 2;
pub const RECORD_MANIFEST_UPDATE: u16 = 3;
pub const RECORD_COMPACTION: u16 = 4;

const MAX_RECORD_LEN: u32 = 64 << 20;
const PUT_PAYLOAD_LEN: usize = 72;
const DELETE_PAYLOAD_LEN: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestDelta {
    Put {
        vector_id: u64,
        location: ArenaLocation,
        page_len: u32,
    },
    Delete {
        vector_id: u64,
        generation: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalRecord {
    Put {
        epoch: u64,
        vector_id: u64,
        generation: u64,
        location: ArenaLocation,
        checksum: u32,
        page_len: u32,
    },
    Delete {
        epoch: u64,
        vector_id: u64,
        generation: u64,
    },
    ManifestUpdate {
        epoch: u64,
        delta: Vec<ManifestDelta>,
    },
    Compaction {
        epoch: u64,
        old_extents: Vec<u64>,
        new_extents: Vec<ExtentEntry>,
        locations: Vec<(u64, ArenaLocation)>,
    },
}

impl WalRecord {
    pub fn epoch(&self) -> u64 {
        match self {
            Self::Put { epoch, .. }
            | Self::Delete { epoch, .. }
            | Self::ManifestUpdate { epoch, .. }
            | Self::Compaction { epoch, .. } => *epoch,
        }
    }

    fn record_type(&self) -> u16 {
        match self {
            Self::Put { .. } => RECORD_PUT,
            Self::Delete { .. } => RECORD_DELETE,
            Self::ManifestUpdate { .. } => RECORD_MANIFEST_UPDATE,
            Self::Compaction { .. } => RECORD_COMPACTION,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("invalid VectorArena WAL magic: {actual:#010x}")]
    InvalidMagic { actual: u32 },
    #[error("unsupported VectorArena WAL version: {actual}")]
    UnsupportedVersion { actual: u16 },
    #[error("invalid VectorArena WAL record: {0}")]
    InvalidRecord(String),
    #[error("VectorArena WAL checksum mismatch: stored {stored:#010x}, computed {computed:#010x}")]
    ChecksumMismatch { stored: u32, computed: u32 },
    #[error("VectorArena WAL record is too large: {actual} bytes")]
    RecordTooLarge { actual: u32 },
}

/// Append-only VectorArena WAL handle.
pub struct ArenaWal {
    file: File,
    path: PathBuf,
    mode: WalMode,
    len: u64,
}

impl ArenaWal {
    pub fn open(path: &Path, mode: WalMode) -> Result<Self, WalError> {
        let valid_len = if path.exists() { scan(path)?.1 } else { 0 };
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path)?;
        file.set_len(valid_len)?;
        let mut file = file;
        file.seek(SeekFrom::End(0))?;
        Ok(Self {
            file,
            path: path.to_path_buf(),
            mode,
            len: valid_len,
        })
    }

    pub fn replay(path: &Path) -> Result<Vec<WalRecord>, WalError> {
        if !path.exists() {
            return Ok(Vec::new());
        }
        Ok(scan(path)?.0)
    }

    pub fn append(&mut self, record: &WalRecord) -> Result<(), WalError> {
        let bytes = encode_record(record)?;
        self.file.write_all_at(&bytes, self.len)?;
        self.file.flush()?;
        if self.mode == WalMode::Strict {
            self.file.sync_all()?;
        }
        self.len += bytes.len() as u64;
        Ok(())
    }

    /// Explicit durability barrier. Periodic callers normally invoke this from
    /// `VectorArena::flush`; Strict already syncs every append.
    pub fn sync(&mut self) -> Result<(), WalError> {
        self.file.flush()?;
        self.file.sync_all()?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), WalError> {
        self.sync()
    }

    pub fn truncate(&mut self, len: u64) -> Result<(), WalError> {
        if len > self.len {
            return Err(WalError::InvalidRecord(format!(
                "cannot grow WAL from {} to {len}",
                self.len
            )));
        }
        self.file.set_len(len)?;
        self.file.seek(SeekFrom::Start(len))?;
        self.file.sync_all()?;
        self.len = len;
        Ok(())
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

pub fn wal_path(arena_dir: &Path) -> PathBuf {
    arena_dir.join("arena.wal")
}

fn scan(path: &Path) -> Result<(Vec<WalRecord>, u64), WalError> {
    let mut file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut records = Vec::new();
    let mut offset = 0u64;

    while offset < file_len {
        let mut header = [0u8; WAL_HEADER_LEN];
        match file.read_exact(&mut header) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error.into()),
        }
        let magic = read_u32(&header, 0);
        if magic != WAL_MAGIC {
            return Err(WalError::InvalidMagic { actual: magic });
        }
        let version = read_u16(&header, 4);
        if version != WAL_VERSION {
            return Err(WalError::UnsupportedVersion { actual: version });
        }
        let record_type = read_u16(&header, 6);
        let record_len = read_u32(&header, 8);
        if read_u32(&header, 12) != 0 || read_u32(&header, 28) != 0 {
            return Err(WalError::InvalidRecord(
                "WAL reserved fields must be zero".into(),
            ));
        }
        let remaining = file_len - offset - WAL_HEADER_LEN as u64;
        if u64::from(record_len) > remaining {
            break;
        }
        if record_len > MAX_RECORD_LEN {
            return Err(WalError::RecordTooLarge { actual: record_len });
        }
        let mut payload = vec![0u8; record_len as usize];
        if let Err(error) = file.read_exact(&mut payload) {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                break;
            }
            return Err(error.into());
        }

        let mut record_bytes = Vec::with_capacity(WAL_HEADER_LEN + payload.len());
        record_bytes.extend_from_slice(&header);
        record_bytes.extend_from_slice(&payload);
        let stored_crc = read_u32(&record_bytes, 24);
        record_bytes[24..28].fill(0);
        let computed_crc = crc32(&record_bytes);
        if computed_crc != stored_crc {
            return Err(WalError::ChecksumMismatch {
                stored: stored_crc,
                computed: computed_crc,
            });
        }
        let record = decode_record(record_type, read_u64(&header, 16), &payload)?;
        records.push(record);
        offset += WAL_HEADER_LEN as u64 + u64::from(record_len);
    }

    Ok((records, offset))
}

fn encode_record(record: &WalRecord) -> Result<Vec<u8>, WalError> {
    let payload = encode_payload(record)?;
    let record_len = u32::try_from(payload.len()).map_err(|_| WalError::RecordTooLarge {
        actual: payload.len().min(u32::MAX as usize) as u32,
    })?;
    if record_len > MAX_RECORD_LEN {
        return Err(WalError::RecordTooLarge { actual: record_len });
    }

    let mut out = vec![0u8; WAL_HEADER_LEN];
    out[0..4].copy_from_slice(&WAL_MAGIC.to_le_bytes());
    out[4..6].copy_from_slice(&WAL_VERSION.to_le_bytes());
    out[6..8].copy_from_slice(&record.record_type().to_le_bytes());
    out[8..12].copy_from_slice(&record_len.to_le_bytes());
    out[16..24].copy_from_slice(&record.epoch().to_le_bytes());
    out.extend_from_slice(&payload);
    let checksum = crc32(&out);
    out[24..28].copy_from_slice(&checksum.to_le_bytes());
    Ok(out)
}

fn encode_payload(record: &WalRecord) -> Result<Vec<u8>, WalError> {
    let mut out = Vec::new();
    match record {
        WalRecord::Put {
            vector_id,
            generation,
            location,
            checksum,
            page_len,
            ..
        } => {
            out.extend_from_slice(&vector_id.to_le_bytes());
            out.extend_from_slice(&generation.to_le_bytes());
            out.extend_from_slice(&encode_location(location));
            out.extend_from_slice(&checksum.to_le_bytes());
            out.extend_from_slice(&page_len.to_le_bytes());
        }
        WalRecord::Delete {
            vector_id,
            generation,
            ..
        } => {
            out.extend_from_slice(&vector_id.to_le_bytes());
            out.extend_from_slice(&generation.to_le_bytes());
        }
        WalRecord::ManifestUpdate { delta, .. } => {
            let count = u32::try_from(delta.len())
                .map_err(|_| WalError::InvalidRecord("too many manifest deltas".into()))?;
            out.extend_from_slice(&count.to_le_bytes());
            out.extend_from_slice(&[0u8; 4]);
            for item in delta {
                match item {
                    ManifestDelta::Put {
                        vector_id,
                        location,
                        page_len,
                    } => {
                        out.extend_from_slice(&1u32.to_le_bytes());
                        out.extend_from_slice(&vector_id.to_le_bytes());
                        out.extend_from_slice(&encode_location(location));
                        out.extend_from_slice(&page_len.to_le_bytes());
                    }
                    ManifestDelta::Delete {
                        vector_id,
                        generation,
                    } => {
                        out.extend_from_slice(&2u32.to_le_bytes());
                        out.extend_from_slice(&vector_id.to_le_bytes());
                        out.extend_from_slice(&generation.to_le_bytes());
                    }
                }
            }
        }
        WalRecord::Compaction {
            old_extents,
            new_extents,
            locations,
            ..
        } => {
            let old_count = u32::try_from(old_extents.len())
                .map_err(|_| WalError::InvalidRecord("too many old extents".into()))?;
            let new_count = u32::try_from(new_extents.len())
                .map_err(|_| WalError::InvalidRecord("too many new extents".into()))?;
            let location_count = u32::try_from(locations.len())
                .map_err(|_| WalError::InvalidRecord("too many compacted locations".into()))?;
            out.extend_from_slice(&old_count.to_le_bytes());
            out.extend_from_slice(&new_count.to_le_bytes());
            out.extend_from_slice(&location_count.to_le_bytes());
            out.extend_from_slice(&[0u8; 4]);
            for extent_id in old_extents {
                out.extend_from_slice(&extent_id.to_le_bytes());
            }
            for extent in new_extents {
                encode_extent(&mut out, *extent);
            }
            for (vector_id, location) in locations {
                out.extend_from_slice(&vector_id.to_le_bytes());
                out.extend_from_slice(&encode_location(location));
            }
        }
    }
    Ok(out)
}

fn decode_record(record_type: u16, epoch: u64, payload: &[u8]) -> Result<WalRecord, WalError> {
    let mut cursor = PayloadCursor::new(payload);
    let record = match record_type {
        RECORD_PUT => {
            if payload.len() != PUT_PAYLOAD_LEN {
                return Err(invalid("PutVector payload must be 72 bytes"));
            }
            let vector_id = cursor.u64()?;
            let generation = cursor.u64()?;
            let location =
                decode_location(cursor.take(48)?).map_err(|error| invalid(error.to_string()))?;
            let checksum = cursor.u32()?;
            let page_len = cursor.u32()?;
            WalRecord::Put {
                epoch,
                vector_id,
                generation,
                location,
                checksum,
                page_len,
            }
        }
        RECORD_DELETE => {
            if payload.len() != DELETE_PAYLOAD_LEN {
                return Err(invalid("DeleteVector payload must be 16 bytes"));
            }
            WalRecord::Delete {
                epoch,
                vector_id: cursor.u64()?,
                generation: cursor.u64()?,
            }
        }
        RECORD_MANIFEST_UPDATE => {
            let count = cursor.u32()? as usize;
            cursor.take(4)?;
            if count > cursor.remaining() / 20 {
                return Err(invalid("manifest delta count exceeds payload"));
            }
            let mut delta = Vec::with_capacity(count);
            for _ in 0..count {
                match cursor.u32()? {
                    1 => {
                        let vector_id = cursor.u64()?;
                        let location = decode_location(cursor.take(48)?)
                            .map_err(|error| invalid(error.to_string()))?;
                        let page_len = cursor.u32()?;
                        delta.push(ManifestDelta::Put {
                            vector_id,
                            location,
                            page_len,
                        });
                    }
                    2 => delta.push(ManifestDelta::Delete {
                        vector_id: cursor.u64()?,
                        generation: cursor.u64()?,
                    }),
                    actual => {
                        return Err(invalid(format!("unknown manifest delta type {actual}")));
                    }
                }
            }
            WalRecord::ManifestUpdate { epoch, delta }
        }
        RECORD_COMPACTION => {
            let old_count = cursor.u32()? as usize;
            let new_count = cursor.u32()? as usize;
            let location_count = cursor.u32()? as usize;
            cursor.take(4)?;
            if old_count > cursor.remaining() / 8
                || new_count > cursor.remaining() / 24
                || location_count > cursor.remaining() / 56
            {
                return Err(invalid("compaction counts exceed payload"));
            }
            let mut old_extents = Vec::with_capacity(old_count);
            let mut new_extents = Vec::with_capacity(new_count);
            let mut locations = Vec::with_capacity(location_count);
            for _ in 0..old_count {
                old_extents.push(cursor.u64()?);
            }
            for _ in 0..new_count {
                let extent_id = cursor.u64()?;
                let len = cursor.u64()?;
                let checksum = cursor.u32()?;
                cursor.take(4)?;
                new_extents.push(ExtentEntry {
                    extent_id,
                    len,
                    checksum,
                });
            }
            for _ in 0..location_count {
                let vector_id = cursor.u64()?;
                let location = decode_location(cursor.take(48)?)
                    .map_err(|error| invalid(error.to_string()))?;
                locations.push((vector_id, location));
            }
            WalRecord::Compaction {
                epoch,
                old_extents,
                new_extents,
                locations,
            }
        }
        actual => return Err(invalid(format!("unknown WAL record type {actual}"))),
    };
    if !cursor.is_empty() {
        return Err(invalid("trailing bytes in WAL payload"));
    }
    Ok(record)
}

fn encode_extent(out: &mut Vec<u8>, extent: ExtentEntry) {
    out.extend_from_slice(&extent.extent_id.to_le_bytes());
    out.extend_from_slice(&extent.len.to_le_bytes());
    out.extend_from_slice(&extent.checksum.to_le_bytes());
    out.extend_from_slice(&[0u8; 4]);
}

struct PayloadCursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> PayloadCursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], WalError> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|&end| end <= self.bytes.len())
            .ok_or_else(|| invalid("payload length overruns input"))?;
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u32(&mut self) -> Result<u32, WalError> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }

    fn u64(&mut self) -> Result<u64, WalError> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.pos
    }

    fn is_empty(&self) -> bool {
        self.remaining() == 0
    }
}

fn invalid(message: impl Into<String>) -> WalError {
    WalError::InvalidRecord(message.into())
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
