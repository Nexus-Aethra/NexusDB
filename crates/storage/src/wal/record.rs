use std::io;

use super::types::{WalRecord, WalRecordKind};

pub(super) const OP_PUT_V2: u8 = 3;
pub(super) const OP_DEL_V2: u8 = 4;
pub(super) const OP_TXN_COMMIT: u8 = 5;
pub(super) const OP_VECTOR_PUT: u8 = 6;
pub(super) const OP_VECTOR_DEL: u8 = 7;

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

/// 记录编码进 buf: [u32 len][u32 crc][payload], payload =
/// [op][u16 db_len][db][u16 tbl_len][tbl][u32 key_len][key][u64 data_id][u64 txn_id][u64 seq][u32 val_len][val].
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
    if db.len() > u16::MAX as usize || table.len() > u16::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "WAL record name too long",
        ));
    }
    let val = value.unwrap_or(&[]);
    let payload_len = 1 + 2 + db.len() + 2 + table.len() + 4 + pkey.len() + 24 + 4 + val.len();
    buf.reserve(8 + payload_len);
    buf.extend_from_slice(&(payload_len as u32).to_le_bytes());
    let crc_pos = buf.len();
    buf.extend_from_slice(&[0u8; 4]);
    let p0 = buf.len();
    buf.push(op);
    buf.extend_from_slice(&(db.len() as u16).to_le_bytes());
    buf.extend_from_slice(db.as_bytes());
    buf.extend_from_slice(&(table.len() as u16).to_le_bytes());
    buf.extend_from_slice(table.as_bytes());
    buf.extend_from_slice(&(pkey.len() as u32).to_le_bytes());
    buf.extend_from_slice(pkey);
    buf.extend_from_slice(&data_id.to_le_bytes());
    buf.extend_from_slice(&txn_id.to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&(val.len() as u32).to_le_bytes());
    buf.extend_from_slice(val);
    let crc = crc32(&buf[p0..]);
    buf[crc_pos..crc_pos + 4].copy_from_slice(&crc.to_le_bytes());
    Ok(())
}

/// 从字节流解码全部完好记录 (torn tail 静默截断).
pub fn decode_records(data: &[u8]) -> Vec<WalRecord> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        if pos + 8 > data.len() {
            break;
        }
        let len = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(data[pos + 4..pos + 8].try_into().unwrap());
        let Some(payload) = data.get(pos + 8..pos + 8 + len) else {
            break; // 长度越界 = torn tail
        };
        if crc32(payload) != crc {
            break; // 校验失败 = torn (其后不可信)
        }
        if let Some(rec) = decode_payload(payload) {
            out.push(rec);
        } else {
            break; // payload 结构坏 (理论上 crc 已挡, 防御)
        }
        pos += 8 + len;
    }
    out
}

fn decode_payload(p: &[u8]) -> Option<WalRecord> {
    let mut pos = 0usize;
    let op = *p.first()?;
    pos += 1;
    let db_len = u16::from_le_bytes(p.get(pos..pos + 2)?.try_into().ok()?) as usize;
    pos += 2;
    let db = String::from_utf8(p.get(pos..pos + db_len)?.to_vec()).ok()?;
    pos += db_len;
    let tbl_len = u16::from_le_bytes(p.get(pos..pos + 2)?.try_into().ok()?) as usize;
    pos += 2;
    let table = String::from_utf8(p.get(pos..pos + tbl_len)?.to_vec()).ok()?;
    pos += tbl_len;
    let key_len = u32::from_le_bytes(p.get(pos..pos + 4)?.try_into().ok()?) as usize;
    pos += 4;
    let pkey = p.get(pos..pos + key_len)?.to_vec();
    pos += key_len;
    let data_id = u64::from_le_bytes(p.get(pos..pos + 8)?.try_into().ok()?);
    pos += 8;
    let txn_id = u64::from_le_bytes(p.get(pos..pos + 8)?.try_into().ok()?);
    pos += 8;
    let seq = u64::from_le_bytes(p.get(pos..pos + 8)?.try_into().ok()?);
    pos += 8;
    let val_len = u32::from_le_bytes(p.get(pos..pos + 4)?.try_into().ok()?) as usize;
    pos += 4;
    let val = p.get(pos..pos + val_len)?.to_vec();
    match op {
        OP_PUT_V2 => Some(WalRecord {
            kind: WalRecordKind::SegmentPut,
            db,
            table,
            pkey,
            value: Some(val),
            data_id,
            txn_id,
            seq,
            txn_commit: false,
        }),
        OP_DEL_V2 => Some(WalRecord {
            kind: WalRecordKind::SegmentDelete,
            db,
            table,
            pkey,
            value: None,
            data_id,
            txn_id,
            seq,
            txn_commit: false,
        }),
        OP_TXN_COMMIT => Some(WalRecord {
            kind: WalRecordKind::TxnCommit,
            db,
            table,
            pkey,
            value: None,
            data_id: 0,
            txn_id,
            seq,
            txn_commit: true,
        }),
        OP_VECTOR_PUT => Some(WalRecord {
            kind: WalRecordKind::VectorPut,
            db,
            table,
            pkey,
            value: Some(val),
            data_id,
            txn_id,
            seq,
            txn_commit: false,
        }),
        OP_VECTOR_DEL => Some(WalRecord {
            kind: WalRecordKind::VectorDelete,
            db,
            table,
            pkey,
            value: None,
            data_id,
            txn_id,
            seq,
            txn_commit: false,
        }),
        _ => None,
    }
}
