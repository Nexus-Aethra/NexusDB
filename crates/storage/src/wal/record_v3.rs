use std::io;

use super::record::{MAX_WAL_RECORD_BYTES, RawRecord, crc32, raw_to_record};
use super::types::{WalRecord, WalRecordKind};

const TYPE_SEGMENT_PUT: u8 = 1;
const TYPE_SEGMENT_DELETE: u8 = 2;
const TYPE_TXN_COMMIT: u8 = 3;
const TYPE_VECTOR_PUT: u8 = 4;
const TYPE_VECTOR_DELETE: u8 = 5;

fn invalid_input(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.to_string())
}

fn type_byte(kind: WalRecordKind) -> u8 {
    match kind {
        WalRecordKind::SegmentPut => TYPE_SEGMENT_PUT,
        WalRecordKind::SegmentDelete => TYPE_SEGMENT_DELETE,
        WalRecordKind::TxnCommit => TYPE_TXN_COMMIT,
        WalRecordKind::VectorPut => TYPE_VECTOR_PUT,
        WalRecordKind::VectorDelete => TYPE_VECTOR_DELETE,
    }
}

fn kind_from_byte(byte: u8) -> Option<WalRecordKind> {
    match byte {
        TYPE_SEGMENT_PUT => Some(WalRecordKind::SegmentPut),
        TYPE_SEGMENT_DELETE => Some(WalRecordKind::SegmentDelete),
        TYPE_TXN_COMMIT => Some(WalRecordKind::TxnCommit),
        TYPE_VECTOR_PUT => Some(WalRecordKind::VectorPut),
        TYPE_VECTOR_DELETE => Some(WalRecordKind::VectorDelete),
        _ => None,
    }
}

/// Encode one v3 record frame: [u32 len][u32 crc][payload], payload starts
/// with [type:u8][lsn:u64] followed by explicit type-specific fields.
/// All validation runs before touching buf.
#[allow(clippy::too_many_arguments)]
pub(super) fn encode_record_v3(
    buf: &mut Vec<u8>,
    kind: WalRecordKind,
    lsn: u64,
    db: &str,
    table: &str,
    pkey: &[u8],
    value: Option<&[u8]>,
    data_id: u64,
    txn_id: u64,
    seq: u64,
) -> io::Result<()> {
    if lsn == 0 {
        return Err(invalid_input("WAL v3 record requires a non-zero LSN"));
    }
    if db.len() > u16::MAX as usize || table.len() > u16::MAX as usize {
        return Err(invalid_input("WAL record name too long"));
    }
    let db_len = u32::try_from(db.len()).map_err(|_| invalid_input("WAL record db too long"))?;
    let table_len =
        u32::try_from(table.len()).map_err(|_| invalid_input("WAL record table too long"))?;
    let key_len =
        u32::try_from(pkey.len()).map_err(|_| invalid_input("WAL record key too long"))?;
    let has_value = matches!(kind, WalRecordKind::SegmentPut | WalRecordKind::VectorPut);
    let val = match (has_value, value) {
        (true, Some(val)) => val,
        (true, None) => return Err(invalid_input("WAL put record is missing its value")),
        (false, Some(_)) => return Err(invalid_input("WAL non-put record must not carry a value")),
        (false, None) => &[],
    };
    let val_len =
        u32::try_from(val.len()).map_err(|_| invalid_input("WAL record value too long"))?;
    let mut payload_len = 1usize
        .checked_add(8)
        .and_then(|n| n.checked_add(4))
        .and_then(|n| n.checked_add(db.len()))
        .and_then(|n| n.checked_add(4))
        .and_then(|n| n.checked_add(table.len()))
        .ok_or_else(|| invalid_input("WAL record size overflow"))?;
    let key_part = 4usize
        .checked_add(pkey.len())
        .ok_or_else(|| invalid_input("WAL record size overflow"))?;
    let fixed = match kind {
        WalRecordKind::SegmentPut => key_part + 24 + 4 + val.len(),
        WalRecordKind::SegmentDelete => key_part + 24,
        WalRecordKind::TxnCommit => 16,
        WalRecordKind::VectorPut => key_part + 24 + 4 + val.len(),
        WalRecordKind::VectorDelete => key_part + 24,
    };
    payload_len = payload_len
        .checked_add(fixed)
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
    buf.push(type_byte(kind));
    buf.extend_from_slice(&lsn.to_le_bytes());
    buf.extend_from_slice(&db_len.to_le_bytes());
    buf.extend_from_slice(db.as_bytes());
    buf.extend_from_slice(&table_len.to_le_bytes());
    buf.extend_from_slice(table.as_bytes());
    match kind {
        WalRecordKind::SegmentPut | WalRecordKind::SegmentDelete => {
            buf.extend_from_slice(&key_len.to_le_bytes());
            buf.extend_from_slice(pkey);
            buf.extend_from_slice(&data_id.to_le_bytes());
            buf.extend_from_slice(&txn_id.to_le_bytes());
            buf.extend_from_slice(&seq.to_le_bytes());
            if kind == WalRecordKind::SegmentPut {
                buf.extend_from_slice(&val_len.to_le_bytes());
                buf.extend_from_slice(val);
            }
        }
        WalRecordKind::TxnCommit => {
            buf.extend_from_slice(&txn_id.to_le_bytes());
            buf.extend_from_slice(&seq.to_le_bytes());
        }
        WalRecordKind::VectorPut | WalRecordKind::VectorDelete => {
            buf.extend_from_slice(&key_len.to_le_bytes());
            buf.extend_from_slice(pkey);
            buf.extend_from_slice(&data_id.to_le_bytes());
            buf.extend_from_slice(&txn_id.to_le_bytes());
            buf.extend_from_slice(&seq.to_le_bytes());
            if kind == WalRecordKind::VectorPut {
                buf.extend_from_slice(&val_len.to_le_bytes());
                buf.extend_from_slice(val);
            }
        }
    }
    let crc = crc32(&buf[p0..]);
    buf[crc_pos..crc_pos + 4].copy_from_slice(&crc.to_le_bytes());
    Ok(())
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

pub(super) fn parse_raw_v3(p: &[u8]) -> Option<RawRecord<'_>> {
    let mut pos = 0usize;
    let kind = kind_from_byte(*p.first()?)?;
    pos += 1;
    let lsn = read_u64(p, &mut pos)?;
    if lsn == 0 {
        return None;
    }
    let db_len = read_u32(p, &mut pos)? as usize;
    let db = read_bytes(p, &mut pos, db_len)?;
    let table_len = read_u32(p, &mut pos)? as usize;
    let table = read_bytes(p, &mut pos, table_len)?;
    let (pkey, data_id, txn_id, seq, value): (&[u8], u64, u64, u64, &[u8]) = match kind {
        WalRecordKind::SegmentPut | WalRecordKind::SegmentDelete => {
            let key_len = read_u32(p, &mut pos)? as usize;
            let pkey = read_bytes(p, &mut pos, key_len)?;
            let data_id = read_u64(p, &mut pos)?;
            let txn_id = read_u64(p, &mut pos)?;
            let seq = read_u64(p, &mut pos)?;
            let value = if kind == WalRecordKind::SegmentPut {
                let val_len = read_u32(p, &mut pos)? as usize;
                read_bytes(p, &mut pos, val_len)?
            } else {
                &[][..]
            };
            (pkey, data_id, txn_id, seq, value)
        }
        WalRecordKind::TxnCommit => {
            let txn_id = read_u64(p, &mut pos)?;
            let seq = read_u64(p, &mut pos)?;
            (&[][..], 0, txn_id, seq, &[][..])
        }
        WalRecordKind::VectorPut | WalRecordKind::VectorDelete => {
            let key_len = read_u32(p, &mut pos)? as usize;
            let pkey = read_bytes(p, &mut pos, key_len)?;
            let data_id = read_u64(p, &mut pos)?;
            let txn_id = read_u64(p, &mut pos)?;
            let seq = read_u64(p, &mut pos)?;
            let value = if kind == WalRecordKind::VectorPut {
                let val_len = read_u32(p, &mut pos)? as usize;
                read_bytes(p, &mut pos, val_len)?
            } else {
                &[][..]
            };
            (pkey, data_id, txn_id, seq, value)
        }
    };
    if pos != p.len() {
        return None;
    }
    Some(RawRecord {
        kind,
        lsn,
        db,
        table,
        pkey,
        data_id,
        txn_id,
        seq,
        value,
    })
}

pub(super) fn decode_payload_v3(p: &[u8]) -> Option<WalRecord> {
    raw_to_record(parse_raw_v3(p)?)
}
