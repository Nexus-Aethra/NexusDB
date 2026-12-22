// SegmentV2 写入格式类型（从 segment.rs 拆出）。
use std::path::{Path, PathBuf};

use super::{
    HANDLE_ALIVE, HANDLE_ENTRY_SIZE, HANDLE_FREE, HANDLE_TOMBSTONE, REC_KIND_EXTENT_DATA,
    REC_KIND_EXTENT_MANIFEST, REC_KIND_TOMBSTONE, REC_KIND_TXN_COMMIT, REC_KIND_VALUE,
};

/// CRC32 (IEEE), same polynomial as storage::wal::crc32.
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                0xEDB8_8320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct RecordLoc {
    pub segment_id: u32,
    pub offset: u32,
    pub len: u16,
}

impl RecordLoc {
    pub fn from_bytes(b: &[u8]) -> Self {
        Self {
            segment_id: u32::from_le_bytes(b[0..4].try_into().unwrap()),
            offset: u32::from_le_bytes(b[4..8].try_into().unwrap()),
            len: u16::from_le_bytes(b[8..10].try_into().unwrap()),
        }
    }
    pub fn to_bytes(self) -> [u8; 12] {
        let mut b = [0u8; 12];
        b[0..4].copy_from_slice(&self.segment_id.to_le_bytes());
        b[4..8].copy_from_slice(&self.offset.to_le_bytes());
        b[8..10].copy_from_slice(&self.len.to_le_bytes());
        b
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct HandleEntry {
    pub segment_id: u32,
    pub offset: u32,
    pub len: u16,
    pub flags: u16,
    pub seq: u64,
}

impl HandleEntry {
    pub fn from_bytes(b: &[u8]) -> Self {
        let loc = u64::from_le_bytes(b[0..8].try_into().unwrap());
        let seq = u64::from_le_bytes(b[8..16].try_into().unwrap());
        Self {
            segment_id: ((loc >> 44) & 0xF_FFFF) as u32,
            offset: ((loc >> 20) & 0xFF_FFFF) as u32,
            len: ((loc >> 4) & 0xFFFF) as u16,
            flags: (loc & 0xF) as u16,
            seq,
        }
    }
    pub fn to_bytes(self) -> [u8; HANDLE_ENTRY_SIZE] {
        let loc = ((self.segment_id as u64 & 0xF_FFFF) << 44)
            | ((self.offset as u64 & 0xFF_FFFF) << 20)
            | ((self.len as u64 & 0xFFFF) << 4)
            | (self.flags as u64 & 0xF);
        let mut b = [0u8; HANDLE_ENTRY_SIZE];
        b[0..8].copy_from_slice(&loc.to_le_bytes());
        b[8..16].copy_from_slice(&self.seq.to_le_bytes());
        b
    }
    pub fn loc(&self) -> RecordLoc {
        RecordLoc {
            segment_id: self.segment_id,
            offset: self.offset,
            len: self.len,
        }
    }
    pub fn flags_name(&self) -> &'static str {
        match self.flags {
            HANDLE_FREE => "free",
            HANDLE_ALIVE => "alive",
            HANDLE_TOMBSTONE => "tombstone",
            _ => "unknown",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct SegmentHeader {
    pub writer_id: u32,
    pub allocation_epoch: u64,
    pub committed_bytes: u64,
    pub record_count: u64,
    pub max_lsn: u64,
    pub header_sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct RecordHeader {
    pub kind: u16,
    pub flags: u16,
    pub data_id: u64,
    pub txn_id: u64,
    pub seq: u64,
    pub epoch: u32,
    pub payload_len: u32,
}

pub fn record_kind_name(kind: u16) -> &'static str {
    match kind {
        REC_KIND_VALUE => "value",
        REC_KIND_TOMBSTONE => "tombstone",
        REC_KIND_EXTENT_MANIFEST => "extent_manifest",
        REC_KIND_EXTENT_DATA => "extent_data",
        REC_KIND_TXN_COMMIT => "txn_commit",
        _ => "unknown",
    }
}

#[derive(Clone, Debug)]
pub struct ScannedRecord {
    pub loc: RecordLoc,
    pub header: RecordHeader,
    pub payload: Vec<u8>,
    pub payload_crc_ok: bool,
}

/// One discovered segment store directory (`segments/db_<hex>`).
#[derive(Debug, Clone)]
pub struct StoreDir {
    pub db_label: String,
    pub db_name: String,
    pub dir: PathBuf,
    pub handles_dir: PathBuf,
    pub segments_dir: PathBuf,
}

impl StoreDir {
    pub fn handles_dir(&self) -> &Path {
        &self.handles_dir
    }
    pub fn segments_dir(&self) -> &Path {
        &self.segments_dir
    }
}
