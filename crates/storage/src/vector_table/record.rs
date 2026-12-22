//! Packed vector record codec (8-byte aligned).

use crate::vector::VectorRef;
use crate::wal::crc32;

use super::error::VectorTableError;
use super::meta::{push_u32, push_u64, read_u16, read_u32, read_u64};

const RECORD_MAGIC: u32 = u32::from_le_bytes(*b"NXVR");
const RECORD_VERSION: u16 = 1;
/// Fixed record header length; records are padded to an 8-byte boundary.
pub const VECTOR_RECORD_HEADER_LEN: usize = 48;

#[derive(Debug, Clone, Copy)]
pub(crate) struct ParsedRecord<'a> {
    pub(crate) key: &'a [u8],
    pub(crate) payload: &'a [u8],
    pub(crate) vector_ref: VectorRef,
    pub(crate) record_len: usize,
    pub(crate) payload_offset_in_record: usize,
}

pub(crate) fn encode_record(key: &[u8], payload: &[u8], vector_ref: VectorRef) -> Vec<u8> {
    let raw_len = VECTOR_RECORD_HEADER_LEN + key.len() + payload.len();
    let record_len = raw_len.div_ceil(8) * 8;
    let mut out = Vec::with_capacity(record_len);
    out.extend_from_slice(&RECORD_MAGIC.to_le_bytes());
    out.extend_from_slice(&RECORD_VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    push_u32(&mut out, key.len() as u32);
    push_u32(&mut out, payload.len() as u32);
    push_u64(&mut out, vector_ref.vector_id);
    push_u64(&mut out, vector_ref.generation);
    push_u32(&mut out, crc32(payload));
    push_u32(&mut out, record_len as u32);
    push_u64(&mut out, 0);
    out.extend_from_slice(key);
    out.extend_from_slice(payload);
    out.resize(record_len, 0);
    out
}

pub(crate) fn parse_record(
    bytes: &[u8],
    offset: usize,
) -> Result<ParsedRecord<'_>, VectorTableError> {
    let header_end = offset
        .checked_add(VECTOR_RECORD_HEADER_LEN)
        .ok_or_else(|| VectorTableError::Corrupt("record offset overflow".into()))?;
    if header_end > bytes.len() {
        return Err(VectorTableError::Corrupt(
            "vector record header truncated".into(),
        ));
    }
    let header = &bytes[offset..header_end];
    if read_u32(header, 0) != Some(RECORD_MAGIC) {
        return Err(VectorTableError::Corrupt(
            "vector record magic mismatch".into(),
        ));
    }
    if read_u16(header, 4) != Some(RECORD_VERSION) {
        return Err(VectorTableError::Corrupt(
            "vector record version mismatch".into(),
        ));
    }
    let key_len = read_u32(header, 8).unwrap_or(0) as usize;
    let payload_len = read_u32(header, 12).unwrap_or(0) as usize;
    let vector_id = read_u64(header, 16).unwrap_or(0);
    let generation = read_u64(header, 24).unwrap_or(0);
    let payload_crc = read_u32(header, 32).unwrap_or(0);
    let record_len = read_u32(header, 36).unwrap_or(0) as usize;
    let min_len = VECTOR_RECORD_HEADER_LEN
        .checked_add(key_len)
        .and_then(|v| v.checked_add(payload_len))
        .ok_or_else(|| VectorTableError::Corrupt("record length overflow".into()))?;
    if record_len < min_len || !record_len.is_multiple_of(8) {
        return Err(VectorTableError::Corrupt(
            "vector record length invalid".into(),
        ));
    }
    let end = offset
        .checked_add(record_len)
        .ok_or_else(|| VectorTableError::Corrupt("record end overflow".into()))?;
    if end > bytes.len() {
        return Err(VectorTableError::Corrupt(
            "vector record exceeds buffer".into(),
        ));
    }
    let key_start = header_end;
    let key_end = key_start + key_len;
    let payload_start = key_end;
    let payload_end = payload_start + payload_len;
    let key = &bytes[key_start..key_end];
    let payload = &bytes[payload_start..payload_end];
    if crc32(payload) != payload_crc {
        return Err(VectorTableError::Corrupt(
            "vector record payload crc mismatch".into(),
        ));
    }
    Ok(ParsedRecord {
        key,
        payload,
        vector_ref: VectorRef {
            vector_id,
            generation,
        },
        record_len,
        payload_offset_in_record: VECTOR_RECORD_HEADER_LEN + key_len,
    })
}
