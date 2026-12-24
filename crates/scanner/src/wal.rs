//! Read-only decoder for current NexusDB WAL segments (v2 and v3).
//!
//! v3 segment layout (see docs/WAL.md): 32-byte header, framed records
//! `[u32 len][u32 crc][payload]`, 32-byte footer. v2 segments have only the
//! framed records. Corrupt/truncated tails are reported, not silently skipped.

use std::io::Read;
use std::path::Path;

const V3_MAGIC: [u8; 8] = *b"NXWAL\0\0\0";
const FOOTER_MAGIC: [u8; 8] = *b"NXEOF\0\0\0";
const HEADER_LEN: usize = 32;
const FOOTER_LEN: usize = 32;
const V3_VERSION: u16 = 3;
const FOOTER_FLAG_HAS_TXN: u32 = 1;
const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;

/// Logical operation carried by one decoded record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalRecordKind {
    SegmentPut,
    SegmentDelete,
    TxnCommit,
    VectorPut,
    VectorDelete,
}

/// A single decoded WAL record.
#[derive(Debug, PartialEq, Eq)]
pub struct WalRecord {
    pub kind: WalRecordKind,
    /// Monotonic LSN from v3; 0 for legacy v2 records.
    pub lsn: u64,
    pub db: String,
    pub table: String,
    pub pkey: Vec<u8>,
    /// `Some(value)` for put kinds, `None` for delete/txn kinds.
    pub value: Option<Vec<u8>>,
    pub data_id: u64,
    pub txn_id: u64,
    pub seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentFormat {
    V2,
    V3,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentEnd {
    CleanEof,
    Complete {
        record_count: u64,
        max_lsn: u64,
        has_txn_records: bool,
    },
    TornTail {
        offset: usize,
    },
    Corrupt {
        offset: usize,
        reason: &'static str,
    },
}

#[derive(Debug)]
pub struct SegmentScan {
    pub format: SegmentFormat,
    pub shard_id: Option<u32>,
    pub segment_seq: Option<u64>,
    pub records: Vec<WalRecord>,
    pub end: SegmentEnd,
}

/// CRC32 (IEEE) with a 256-entry lookup table.
pub fn crc32(data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, e) in t.iter_mut().enumerate() {
            let mut c = i as u32;
            for _ in 0..8 {
                c = if c & 1 == 1 {
                    0xEDB8_8320 ^ (c >> 1)
                } else {
                    c >> 1
                };
            }
            *e = c;
        }
        t
    });
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc = table[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

fn read_u32(p: &[u8], pos: &mut usize) -> Option<u32> {
    let end = pos.checked_add(4)?;
    let value = u32::from_le_bytes(p.get(*pos..end)?.try_into().ok()?);
    *pos = end;
    Some(value)
}

fn read_u64(p: &[u8], pos: &mut usize) -> Option<u64> {
    let end = pos.checked_add(8)?;
    let value = u64::from_le_bytes(p.get(*pos..end)?.try_into().ok()?);
    *pos = end;
    Some(value)
}

fn read_bytes<'a>(p: &'a [u8], pos: &mut usize, len: usize) -> Option<&'a [u8]> {
    let end = pos.checked_add(len)?;
    let bytes = p.get(*pos..end)?;
    *pos = end;
    Some(bytes)
}

fn strange_name(raw: &[u8]) -> Option<String> {
    String::from_utf8(raw.to_vec()).ok()
}

fn decode_v2_payload(p: &[u8]) -> Option<WalRecord> {
    let mut pos = 0usize;
    let op = *p.first()?;
    pos += 1;
    let db_len = u16::from_le_bytes(p.get(pos..pos + 2)?.try_into().ok()?) as usize;
    pos += 2;
    let db = strange_name(read_bytes(p, &mut pos, db_len)?)?;
    let table_len = u16::from_le_bytes(p.get(pos..pos + 2)?.try_into().ok()?) as usize;
    pos += 2;
    let table = strange_name(read_bytes(p, &mut pos, table_len)?)?;
    let key_len = u32::from_le_bytes(p.get(pos..pos + 4)?.try_into().ok()?) as usize;
    pos += 4;
    let pkey = read_bytes(p, &mut pos, key_len)?.to_vec();
    let data_id = read_u64(p, &mut pos)?;
    let txn_id = read_u64(p, &mut pos)?;
    let seq = read_u64(p, &mut pos)?;
    let val_len = u32::from_le_bytes(p.get(pos..pos + 4)?.try_into().ok()?) as usize;
    pos += 4;
    let value = read_bytes(p, &mut pos, val_len)?;
    if pos != p.len() {
        return None;
    }
    let kind = match op {
        3 => WalRecordKind::SegmentPut,
        4 => WalRecordKind::SegmentDelete,
        5 => WalRecordKind::TxnCommit,
        6 => WalRecordKind::VectorPut,
        7 => WalRecordKind::VectorDelete,
        _ => return None,
    };
    let value = matches!(kind, WalRecordKind::SegmentPut | WalRecordKind::VectorPut)
        .then(|| value.to_vec());
    Some(WalRecord {
        kind,
        lsn: 0,
        db,
        table,
        pkey,
        value,
        data_id,
        txn_id,
        seq,
    })
}

fn decode_v3_payload(p: &[u8]) -> Option<WalRecord> {
    let mut pos = 0usize;
    let kind = match *p.first()? {
        1 => WalRecordKind::SegmentPut,
        2 => WalRecordKind::SegmentDelete,
        3 => WalRecordKind::TxnCommit,
        4 => WalRecordKind::VectorPut,
        5 => WalRecordKind::VectorDelete,
        _ => return None,
    };
    pos += 1;
    let lsn = read_u64(p, &mut pos)?;
    if lsn == 0 {
        return None;
    }
    let db_len = read_u32(p, &mut pos)? as usize;
    let db = strange_name(read_bytes(p, &mut pos, db_len)?)?;
    let table_len = read_u32(p, &mut pos)? as usize;
    let table = strange_name(read_bytes(p, &mut pos, table_len)?)?;
    let (pkey, data_id, txn_id, seq, value) = match kind {
        WalRecordKind::SegmentPut | WalRecordKind::SegmentDelete => {
            let key_len = read_u32(p, &mut pos)? as usize;
            let pkey = read_bytes(p, &mut pos, key_len)?.to_vec();
            let data_id = read_u64(p, &mut pos)?;
            let txn_id = read_u64(p, &mut pos)?;
            let seq = read_u64(p, &mut pos)?;
            let value = if kind == WalRecordKind::SegmentPut {
                let len = read_u32(p, &mut pos)? as usize;
                Some(read_bytes(p, &mut pos, len)?.to_vec())
            } else {
                None
            };
            (pkey, data_id, txn_id, seq, value)
        }
        WalRecordKind::TxnCommit => {
            let txn_id = read_u64(p, &mut pos)?;
            let seq = read_u64(p, &mut pos)?;
            (Vec::new(), 0, txn_id, seq, None)
        }
        WalRecordKind::VectorPut | WalRecordKind::VectorDelete => {
            let key_len = read_u32(p, &mut pos)? as usize;
            let pkey = read_bytes(p, &mut pos, key_len)?.to_vec();
            let data_id = read_u64(p, &mut pos)?;
            let txn_id = read_u64(p, &mut pos)?;
            let seq = read_u64(p, &mut pos)?;
            let value = if kind == WalRecordKind::VectorPut {
                let len = read_u32(p, &mut pos)? as usize;
                Some(read_bytes(p, &mut pos, len)?.to_vec())
            } else {
                None
            };
            (pkey, data_id, txn_id, seq, value)
        }
    };
    if pos != p.len() {
        return None;
    }
    Some(WalRecord {
        kind,
        lsn,
        db,
        table,
        pkey,
        value,
        data_id,
        txn_id,
        seq,
    })
}

fn affects_txn_scan(kind: WalRecordKind, txn_id: u64) -> bool {
    kind == WalRecordKind::TxnCommit
        || (matches!(
            kind,
            WalRecordKind::SegmentPut | WalRecordKind::SegmentDelete
        ) && txn_id != 0)
}

fn scan_v2(data: &[u8]) -> SegmentScan {
    let mut records = Vec::new();
    let mut pos = 0usize;
    let end = loop {
        if pos == data.len() {
            break SegmentEnd::CleanEof;
        }
        if pos + 8 > data.len() {
            break SegmentEnd::TornTail { offset: pos };
        }
        let len = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap());
        if len > MAX_RECORD_BYTES {
            break SegmentEnd::Corrupt {
                offset: pos,
                reason: "record length exceeds limit",
            };
        }
        let Some(payload) = data.get(pos + 8..pos + 8 + len) else {
            break SegmentEnd::TornTail { offset: pos };
        };
        if crc32(payload) != crc {
            break SegmentEnd::Corrupt {
                offset: pos,
                reason: "record crc mismatch",
            };
        }
        let Some(record) = decode_v2_payload(payload) else {
            break SegmentEnd::Corrupt {
                offset: pos,
                reason: "invalid v2 record payload",
            };
        };
        records.push(record);
        pos += 8 + len;
    };
    SegmentScan {
        format: SegmentFormat::V2,
        shard_id: None,
        segment_seq: None,
        records,
        end,
    }
}

fn scan_v3(data: &[u8]) -> SegmentScan {
    let mut records = Vec::new();
    let mut result = SegmentScan {
        format: SegmentFormat::V3,
        shard_id: None,
        segment_seq: None,
        records: Vec::new(),
        end: SegmentEnd::CleanEof,
    };
    if data.len() < HEADER_LEN {
        result.end = SegmentEnd::TornTail { offset: 0 };
        return result;
    }
    let header = &data[..HEADER_LEN];
    if header[8..10] != V3_VERSION.to_le_bytes() {
        result.end = SegmentEnd::Corrupt {
            offset: 0,
            reason: "unsupported WAL segment version",
        };
        return result;
    }
    if header[10..12] != [0, 0] || header[28..32] != [0, 0, 0, 0] {
        result.end = SegmentEnd::Corrupt {
            offset: 0,
            reason: "unsupported WAL segment header flags",
        };
        return result;
    }
    let stored = u32::from_le_bytes(header[24..28].try_into().unwrap());
    if stored != crc32(&header[0..24]) {
        result.end = SegmentEnd::Corrupt {
            offset: 0,
            reason: "segment header checksum mismatch",
        };
        return result;
    }
    result.shard_id = Some(u32::from_le_bytes(header[12..16].try_into().unwrap()));
    result.segment_seq = Some(u64::from_le_bytes(header[16..24].try_into().unwrap()));

    let mut pos = HEADER_LEN;
    let mut record_count = 0u64;
    let mut max_lsn = 0u64;
    let mut last_lsn = 0u64;
    let mut has_txn_records = false;
    let end = loop {
        if pos == data.len() {
            break SegmentEnd::CleanEof;
        }
        if pos + 8 > data.len() {
            break SegmentEnd::TornTail { offset: pos };
        }
        if data[pos..pos + 8] == FOOTER_MAGIC {
            if pos + FOOTER_LEN > data.len() {
                break SegmentEnd::TornTail { offset: pos };
            }
            let footer = &data[pos..pos + FOOTER_LEN];
            if footer[28..32] != crc32(&footer[0..28]).to_le_bytes() {
                break SegmentEnd::Corrupt {
                    offset: pos,
                    reason: "segment footer checksum mismatch",
                };
            }
            let flags = u32::from_le_bytes(footer[24..28].try_into().unwrap());
            if flags & !FOOTER_FLAG_HAS_TXN != 0 {
                break SegmentEnd::Corrupt {
                    offset: pos,
                    reason: "unsupported WAL footer flags",
                };
            }
            let footer_count = u64::from_le_bytes(footer[8..16].try_into().unwrap());
            let footer_max_lsn = u64::from_le_bytes(footer[16..24].try_into().unwrap());
            let footer_has_txn = flags & FOOTER_FLAG_HAS_TXN != 0;
            if footer_count != record_count
                || footer_max_lsn != max_lsn
                || footer_has_txn != has_txn_records
            {
                break SegmentEnd::Corrupt {
                    offset: pos,
                    reason: "segment footer summary mismatch",
                };
            }
            if pos + FOOTER_LEN != data.len() {
                break SegmentEnd::Corrupt {
                    offset: pos,
                    reason: "trailing bytes after segment footer",
                };
            }
            break SegmentEnd::Complete {
                record_count,
                max_lsn,
                has_txn_records,
            };
        }
        let len = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap());
        if len > MAX_RECORD_BYTES {
            break SegmentEnd::Corrupt {
                offset: pos,
                reason: "record length exceeds limit",
            };
        }
        let Some(payload) = data.get(pos + 8..pos + 8 + len) else {
            break SegmentEnd::TornTail { offset: pos };
        };
        if crc32(payload) != crc {
            break SegmentEnd::Corrupt {
                offset: pos,
                reason: "record crc mismatch",
            };
        }
        let Some(record) = decode_v3_payload(payload) else {
            break SegmentEnd::Corrupt {
                offset: pos,
                reason: "invalid v3 record payload",
            };
        };
        if record.lsn <= last_lsn {
            break SegmentEnd::Corrupt {
                offset: pos,
                reason: "non-monotonic WAL LSN",
            };
        }
        last_lsn = record.lsn;
        max_lsn = max_lsn.max(record.lsn);
        record_count = record_count.saturating_add(1);
        has_txn_records |= affects_txn_scan(record.kind, record.txn_id);
        records.push(record);
        pos += 8 + len;
    };
    result.records = records;
    result.end = end;
    result
}

/// Scan one v2/v3 WAL segment, reporting format, identity, records and end state.
pub fn scan_segment(data: &[u8]) -> SegmentScan {
    if data.len() >= 8 && data[0..8] == V3_MAGIC {
        scan_v3(data)
    } else {
        scan_v2(data)
    }
}

/// Decode all intact records from a WAL segment (compat helper).
pub fn decode_records(data: &[u8]) -> Vec<WalRecord> {
    scan_segment(data).records
}

/// Read and decode a WAL segment file.
pub fn read_wal_file(path: &Path) -> std::io::Result<Vec<WalRecord>> {
    let mut f = std::fs::File::open(path)?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf)?;
    Ok(decode_records(&buf))
}

#[cfg(test)]
mod tests;
