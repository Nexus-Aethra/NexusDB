#[cfg(test)]
use std::io;

use super::format::{FOOTER_MAGIC, HEADER_LEN, SegmentHeader, V3_MAGIC};
use super::record_v3::decode_payload_v3;
use super::types::{WalRecord, WalRecordKind};

pub(super) const OP_PUT_V2: u8 = 3;
pub(super) const OP_DEL_V2: u8 = 4;
pub(super) const OP_TXN_COMMIT: u8 = 5;
pub(super) const OP_VECTOR_PUT: u8 = 6;
pub(super) const OP_VECTOR_DEL: u8 = 7;

/// Upper bound for one WAL record payload; guards against corrupt length
/// prefixes triggering multi-gigabyte allocations.
pub(super) const MAX_WAL_RECORD_BYTES: usize = 64 * 1024 * 1024;

/// CRC32 (IEEE) 查表实现 (零依赖; ⭐ v2/F62 pub — OCC 读集指纹复用).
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

#[cfg(test)]
fn invalid_input(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.to_string())
}

/// v2 记录编码 (legacy 兼容/单元测试): [u32 len][u32 crc][payload], payload =
/// [op][u16 db_len][db][u16 tbl_len][tbl][u32 key_len][key][u64 data_id][u64 txn_id][u64 seq][u32 val_len][val].
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn encode_record_v2(
    buf: &mut Vec<u8>,
    op: u8,
    db: &str,
    table: &str,
    pkey: &[u8],
    value: Option<&[u8]>,
    data_id: u64,
    txn_id: u64,
    seq: u64,
) -> io::Result<()> {
    if !matches!(
        op,
        OP_PUT_V2 | OP_DEL_V2 | OP_TXN_COMMIT | OP_VECTOR_PUT | OP_VECTOR_DEL
    ) {
        return Err(invalid_input("WAL record opcode is unknown"));
    }
    if db.len() > u16::MAX as usize || table.len() > u16::MAX as usize {
        return Err(invalid_input("WAL record name too long"));
    }
    let pkey_len =
        u32::try_from(pkey.len()).map_err(|_| invalid_input("WAL record key too long"))?;
    let val = value.unwrap_or(&[]);
    let val_len =
        u32::try_from(val.len()).map_err(|_| invalid_input("WAL record value too long"))?;
    let payload_len = 1usize
        .checked_add(2)
        .and_then(|n| n.checked_add(db.len()))
        .and_then(|n| n.checked_add(2))
        .and_then(|n| n.checked_add(table.len()))
        .and_then(|n| n.checked_add(4))
        .and_then(|n| n.checked_add(pkey.len()))
        .and_then(|n| n.checked_add(24))
        .and_then(|n| n.checked_add(4))
        .and_then(|n| n.checked_add(val.len()))
        .ok_or_else(|| invalid_input("WAL record size overflow"))?;
    if payload_len > MAX_WAL_RECORD_BYTES {
        return Err(invalid_input("WAL record exceeds maximum size"));
    }
    let payload_len =
        u32::try_from(payload_len).map_err(|_| invalid_input("WAL record too large"))?;
    buf.reserve(8 + payload_len as usize);
    buf.extend_from_slice(&payload_len.to_le_bytes());
    let crc_pos = buf.len();
    buf.extend_from_slice(&[0u8; 4]);
    let p0 = buf.len();
    buf.push(op);
    buf.extend_from_slice(&(db.len() as u16).to_le_bytes());
    buf.extend_from_slice(db.as_bytes());
    buf.extend_from_slice(&(table.len() as u16).to_le_bytes());
    buf.extend_from_slice(table.as_bytes());
    buf.extend_from_slice(&pkey_len.to_le_bytes());
    buf.extend_from_slice(pkey);
    buf.extend_from_slice(&data_id.to_le_bytes());
    buf.extend_from_slice(&txn_id.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&val_len.to_le_bytes());
    buf.extend_from_slice(val);
    let crc = crc32(&buf[p0..]);
    buf[crc_pos..crc_pos + 4].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

pub(super) struct RawRecord<'a> {
    pub(super) kind: WalRecordKind,
    pub(super) lsn: u64,
    pub(super) db: &'a [u8],
    pub(super) table: &'a [u8],
    pub(super) pkey: &'a [u8],
    pub(super) data_id: u64,
    pub(super) txn_id: u64,
    pub(super) seq: u64,
    pub(super) value: &'a [u8],
}

pub(super) fn parse_raw_v2(p: &[u8]) -> Option<RawRecord<'_>> {
    let mut pos = 0usize;
    let op = *p.first()?;
    let kind = match op {
        OP_PUT_V2 => WalRecordKind::SegmentPut,
        OP_DEL_V2 => WalRecordKind::SegmentDelete,
        OP_TXN_COMMIT => WalRecordKind::TxnCommit,
        OP_VECTOR_PUT => WalRecordKind::VectorPut,
        OP_VECTOR_DEL => WalRecordKind::VectorDelete,
        _ => return None,
    };
    pos += 1;
    let db_len = u16::from_le_bytes(p.get(pos..pos + 2)?.try_into().ok()?) as usize;
    pos += 2;
    let db_end = pos.checked_add(db_len)?;
    let db = p.get(pos..db_end)?;
    pos = db_end;
    let tbl_len = u16::from_le_bytes(p.get(pos..pos + 2)?.try_into().ok()?) as usize;
    pos += 2;
    let tbl_end = pos.checked_add(tbl_len)?;
    let table = p.get(pos..tbl_end)?;
    pos = tbl_end;
    let key_len = u32::from_le_bytes(p.get(pos..pos + 4)?.try_into().ok()?) as usize;
    pos += 4;
    let key_end = pos.checked_add(key_len)?;
    let pkey = p.get(pos..key_end)?;
    pos = key_end;
    let data_id = u64::from_le_bytes(p.get(pos..pos + 8)?.try_into().ok()?);
    pos += 8;
    let txn_id = u64::from_le_bytes(p.get(pos..pos + 8)?.try_into().ok()?);
    pos += 8;
    let seq = u64::from_le_bytes(p.get(pos..pos + 8)?.try_into().ok()?);
    pos += 8;
    let val_len = u32::from_le_bytes(p.get(pos..pos + 4)?.try_into().ok()?) as usize;
    pos += 4;
    let val_end = pos.checked_add(val_len)?;
    let value = p.get(pos..val_end)?;
    if val_end != p.len() {
        return None;
    }
    Some(RawRecord {
        kind,
        lsn: 0,
        db,
        table,
        pkey,
        data_id,
        txn_id,
        seq,
        value,
    })
}

pub(super) fn raw_to_record(raw: RawRecord<'_>) -> Option<WalRecord> {
    let db = String::from_utf8(raw.db.to_vec()).ok()?;
    let table = String::from_utf8(raw.table.to_vec()).ok()?;
    let pkey = raw.pkey.to_vec();
    let value = match raw.kind {
        WalRecordKind::SegmentPut | WalRecordKind::VectorPut => Some(raw.value.to_vec()),
        _ => None,
    };
    Some(WalRecord {
        kind: raw.kind,
        db,
        table,
        pkey,
        value,
        data_id: if raw.kind == WalRecordKind::TxnCommit {
            0
        } else {
            raw.data_id
        },
        txn_id: raw.txn_id,
        seq: raw.seq,
        txn_commit: raw.kind == WalRecordKind::TxnCommit,
        lsn: raw.lsn,
    })
}

pub(super) fn decode_payload_v2(p: &[u8]) -> Option<WalRecord> {
    raw_to_record(parse_raw_v2(p)?)
}

pub(super) fn raw_names_valid(raw: &RawRecord<'_>) -> bool {
    std::str::from_utf8(raw.db).is_ok() && std::str::from_utf8(raw.table).is_ok()
}

/// Whether this record requires the transaction commit scan.
pub(super) fn affects_txn_scan(kind: WalRecordKind, txn_id: u64) -> bool {
    kind == WalRecordKind::TxnCommit
        || (matches!(
            kind,
            WalRecordKind::SegmentPut | WalRecordKind::SegmentDelete
        ) && txn_id != 0)
}

/// Lenient in-memory iterator (stops silently on torn/corrupt data);
/// supports both legacy v2 frames and whole v3 segment bytes.
pub struct WalRecordIter<'a> {
    data: &'a [u8],
    pos: usize,
    done: bool,
    v3: bool,
}

impl Iterator for WalRecordIter<'_> {
    type Item = WalRecord;

    fn next(&mut self) -> Option<WalRecord> {
        if self.done {
            return None;
        }
        if self.v3
            && self.pos + 8 <= self.data.len()
            && self.data[self.pos..self.pos + 8] == FOOTER_MAGIC
        {
            self.done = true;
            return None;
        }
        if self.pos + 8 > self.data.len() {
            self.done = true;
            return None;
        }
        let len = u32::from_le_bytes(self.data[self.pos..self.pos + 4].try_into().ok()?) as usize;
        let crc = u32::from_le_bytes(self.data[self.pos + 4..self.pos + 8].try_into().ok()?);
        if len > MAX_WAL_RECORD_BYTES {
            self.done = true;
            return None;
        }
        let Some(payload) = self.data.get(self.pos + 8..self.pos + 8 + len) else {
            self.done = true;
            return None;
        };
        if crc32(payload) != crc {
            self.done = true;
            return None;
        }
        let record = if self.v3 {
            decode_payload_v3(payload)
        } else {
            decode_payload_v2(payload)
        };
        let Some(record) = record else {
            self.done = true;
            return None;
        };
        self.pos += 8 + len;
        Some(record)
    }
}

/// Iterate in-memory v2 frames or a complete v3 segment (header/footer skipped).
pub fn decode_records_iter(data: &[u8]) -> WalRecordIter<'_> {
    let mut iter = WalRecordIter {
        data,
        pos: 0,
        done: false,
        v3: false,
    };
    if data.len() >= 8 && data[0..8] == V3_MAGIC {
        let parsed = data
            .get(0..HEADER_LEN)
            .and_then(|head| SegmentHeader::decode(head.try_into().ok()?).ok());
        if parsed.is_some() {
            iter.pos = HEADER_LEN;
            iter.v3 = true;
        } else {
            iter.done = true;
        }
    }
    iter
}

/// 从字节流解码全部完好记录 (torn/corrupt tail 静默截断; 兼容 helper).
pub fn decode_records(data: &[u8]) -> Vec<WalRecord> {
    decode_records_iter(data).collect()
}
