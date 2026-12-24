use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

use super::record::crc32;

pub(super) const V3_MAGIC: [u8; 8] = *b"NXWAL\0\0\0";
pub(super) const FOOTER_MAGIC: [u8; 8] = *b"NXEOF\0\0\0";
pub(super) const HEADER_LEN: usize = 32;
pub(super) const FOOTER_LEN: usize = 32;
const V3_VERSION: u16 = 3;
const FOOTER_FLAG_HAS_TXN: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SegmentHeader {
    pub shard_id: u32,
    pub seq: u64,
}

impl SegmentHeader {
    pub(super) fn encode(&self) -> [u8; HEADER_LEN] {
        let mut out = [0u8; HEADER_LEN];
        out[0..8].copy_from_slice(&V3_MAGIC);
        out[8..10].copy_from_slice(&V3_VERSION.to_le_bytes());
        out[10..12].copy_from_slice(&0u16.to_le_bytes());
        out[12..16].copy_from_slice(&self.shard_id.to_le_bytes());
        out[16..24].copy_from_slice(&self.seq.to_le_bytes());
        let crc = crc32(&out[0..24]);
        out[24..28].copy_from_slice(&crc.to_le_bytes());
        out
    }

    pub(super) fn decode(bytes: &[u8; HEADER_LEN]) -> Result<Self, &'static str> {
        if bytes[0..8] != V3_MAGIC {
            return Err("invalid segment magic");
        }
        let version = u16::from_le_bytes(bytes[8..10].try_into().unwrap());
        if version != V3_VERSION {
            return Err("unsupported WAL segment version");
        }
        let flags = u16::from_le_bytes(bytes[10..12].try_into().unwrap());
        if flags != 0 {
            return Err("unsupported WAL segment flags");
        }
        let stored = u32::from_le_bytes(bytes[24..28].try_into().unwrap());
        if stored != crc32(&bytes[0..24]) {
            return Err("segment header checksum mismatch");
        }
        let reserved = u32::from_le_bytes(bytes[28..32].try_into().unwrap());
        if reserved != 0 {
            return Err("invalid segment header reserved field");
        }
        Ok(Self {
            shard_id: u32::from_le_bytes(bytes[12..16].try_into().unwrap()),
            seq: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SegmentFooter {
    pub record_count: u64,
    pub max_lsn: u64,
    pub has_txn_records: bool,
}

impl SegmentFooter {
    pub(super) fn new(record_count: u64, max_lsn: u64, has_txn_records: bool) -> Self {
        Self {
            record_count,
            max_lsn,
            has_txn_records,
        }
    }

    pub(super) fn encode(&self) -> [u8; FOOTER_LEN] {
        let mut out = [0u8; FOOTER_LEN];
        out[0..8].copy_from_slice(&FOOTER_MAGIC);
        out[8..16].copy_from_slice(&self.record_count.to_le_bytes());
        out[16..24].copy_from_slice(&self.max_lsn.to_le_bytes());
        let flags = if self.has_txn_records {
            FOOTER_FLAG_HAS_TXN
        } else {
            0
        };
        out[24..28].copy_from_slice(&flags.to_le_bytes());
        let crc = crc32(&out[0..28]);
        out[28..32].copy_from_slice(&crc.to_le_bytes());
        out
    }

    pub(super) fn decode(bytes: &[u8; FOOTER_LEN]) -> Result<Self, &'static str> {
        if bytes[0..8] != FOOTER_MAGIC {
            return Err("invalid segment footer magic");
        }
        let stored = u32::from_le_bytes(bytes[28..32].try_into().unwrap());
        if stored != crc32(&bytes[0..28]) {
            return Err("segment footer checksum mismatch");
        }
        let flags = u32::from_le_bytes(bytes[24..28].try_into().unwrap());
        if flags & !FOOTER_FLAG_HAS_TXN != 0 {
            return Err("unsupported WAL footer flags");
        }
        Ok(Self {
            record_count: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
            max_lsn: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            has_txn_records: flags & FOOTER_FLAG_HAS_TXN != 0,
        })
    }
}

/// Inspect a v3 segment footer without replaying its records. Returns None for
/// legacy v2 segments, active segments without a footer, or unreadable footers
/// (the full replay scan remains responsible for reporting corruption).
pub(crate) fn inspect_has_txn_records(path: &Path) -> io::Result<Option<bool>> {
    let mut file = std::fs::File::open(path)?;
    let len = file.metadata()?.len();
    if len < (HEADER_LEN + FOOTER_LEN) as u64 {
        return Ok(None);
    }
    let mut head = [0u8; 8];
    file.read_exact(&mut head)?;
    if head != V3_MAGIC {
        return Ok(None);
    }
    file.seek(SeekFrom::End(-(FOOTER_LEN as i64)))?;
    let mut tail = [0u8; FOOTER_LEN];
    file.read_exact(&mut tail)?;
    let Ok(footer) = SegmentFooter::decode(&tail) else {
        return Ok(None);
    };
    Ok(Some(footer.has_txn_records))
}
