// SegmentV2 头/记录编解码（从 segment.rs 拆出）。
use super::*;

pub fn decode_segment_slot(slot: &[u8]) -> Option<SegmentHeader> {
    if slot.len() < 60 || slot[0..8] != SEG_MAGIC {
        return None;
    }
    if u32::from_le_bytes(slot[8..12].try_into().ok()?) != 1 {
        return None;
    }
    let stored = u32::from_le_bytes(slot[56..60].try_into().ok()?);
    if crc32(&slot[0..56]) != stored {
        return None;
    }
    let h = SegmentHeader {
        writer_id: u32::from_le_bytes(slot[12..16].try_into().ok()?),
        allocation_epoch: u64::from_le_bytes(slot[16..24].try_into().ok()?),
        committed_bytes: u64::from_le_bytes(slot[24..32].try_into().ok()?),
        record_count: u64::from_le_bytes(slot[32..40].try_into().ok()?),
        max_lsn: u64::from_le_bytes(slot[40..48].try_into().ok()?),
        header_sequence: u64::from_le_bytes(slot[48..56].try_into().ok()?),
    };
    if h.committed_bytes < SEGMENT_DATA_START || h.committed_bytes > 8 * 1024 * 1024 {
        return None;
    }
    Some(h)
}

pub fn encode_segment_slot(h: &SegmentHeader) -> [u8; SEGMENT_HEADER_SLOT] {
    let mut slot = [0u8; SEGMENT_HEADER_SLOT];
    slot[0..8].copy_from_slice(&SEG_MAGIC);
    slot[8..12].copy_from_slice(&1u32.to_le_bytes());
    slot[12..16].copy_from_slice(&h.writer_id.to_le_bytes());
    slot[16..24].copy_from_slice(&h.allocation_epoch.to_le_bytes());
    slot[24..32].copy_from_slice(&h.committed_bytes.to_le_bytes());
    slot[32..40].copy_from_slice(&h.record_count.to_le_bytes());
    slot[40..48].copy_from_slice(&h.max_lsn.to_le_bytes());
    slot[48..56].copy_from_slice(&h.header_sequence.to_le_bytes());
    let crc = crc32(&slot[0..56]);
    slot[56..60].copy_from_slice(&crc.to_le_bytes());
    slot
}

pub fn decode_record(bytes: &[u8]) -> Result<(RecordHeader, &[u8], bool), String> {
    if bytes.len() < RECORD_HEADER_SIZE {
        return Err("short record header".into());
    }
    if bytes[0..4] != REC_MAGIC {
        return Err("bad record magic".into());
    }
    if u16::from_le_bytes(bytes[4..6].try_into().unwrap()) != 1 {
        return Err("bad record version".into());
    }
    if u16::from_le_bytes(bytes[10..12].try_into().unwrap()) as usize != RECORD_HEADER_SIZE {
        return Err("bad record header_len".into());
    }
    let stored_hcrc = u32::from_le_bytes(bytes[48..52].try_into().unwrap());
    if crc32(&bytes[0..48]) != stored_hcrc {
        return Err("record header crc mismatch".into());
    }
    let total_len = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
    if total_len != bytes.len() {
        return Err(format!("record total_len {total_len} != {}", bytes.len()));
    }
    let flags = u16::from_le_bytes(bytes[8..10].try_into().unwrap());
    let payload_len = u32::from_le_bytes(bytes[44..48].try_into().unwrap()) as usize;
    if RECORD_HEADER_SIZE + payload_len > total_len {
        return Err("payload out of bounds".into());
    }
    let payload = &bytes[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + payload_len];
    let mut payload_crc_ok = true;
    if flags & REC_FLAG_PAYLOAD_CRC != 0 {
        let stored = u32::from_le_bytes(bytes[52..56].try_into().unwrap());
        payload_crc_ok = crc32(payload) == stored;
    }
    Ok((
        RecordHeader {
            kind: u16::from_le_bytes(bytes[6..8].try_into().unwrap()),
            flags,
            data_id: u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
            txn_id: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
            seq: u64::from_le_bytes(bytes[32..40].try_into().unwrap()),
            epoch: u32::from_le_bytes(bytes[40..44].try_into().unwrap()),
            payload_len: payload_len as u32,
        },
        payload,
        payload_crc_ok,
    ))
}

/// Build a record (used by migration writer).
pub fn build_record(
    kind: u16,
    data_id: u64,
    txn_id: u64,
    seq: u64,
    epoch: u32,
    payload: &[u8],
) -> Result<Vec<u8>, String> {
    if payload.len() > MAX_INLINE_PAYLOAD {
        return Err(format!("payload too large: {}", payload.len()));
    }
    let pad = (8 - ((RECORD_HEADER_SIZE + payload.len()) % 8)) % 8;
    let total = RECORD_HEADER_SIZE + payload.len() + pad;
    if total > u16::MAX as usize {
        return Err(format!("record total too large: {total}"));
    }
    let mut out = vec![0u8; total];
    out[0..4].copy_from_slice(&REC_MAGIC);
    out[4..6].copy_from_slice(&1u16.to_le_bytes());
    out[6..8].copy_from_slice(&kind.to_le_bytes());
    out[8..10].copy_from_slice(&0u16.to_le_bytes());
    out[10..12].copy_from_slice(&(RECORD_HEADER_SIZE as u16).to_le_bytes());
    out[12..16].copy_from_slice(&(total as u32).to_le_bytes());
    out[16..24].copy_from_slice(&data_id.to_le_bytes());
    out[24..32].copy_from_slice(&txn_id.to_le_bytes());
    out[32..40].copy_from_slice(&seq.to_le_bytes());
    out[40..44].copy_from_slice(&epoch.to_le_bytes());
    out[44..48].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    let hcrc = crc32(&out[0..48]);
    out[48..52].copy_from_slice(&hcrc.to_le_bytes());
    out[64..64 + payload.len()].copy_from_slice(payload);
    Ok(out)
}

pub(super) fn decode_db_label(label: &str) -> String {
    let hexpart = label.strip_prefix("db_").unwrap_or(label);
    if hexpart.len() % 2 == 0 && hexpart.chars().all(|c| c.is_ascii_hexdigit()) {
        if let Ok(bytes) = hex::decode(hexpart) {
            if let Ok(s) = String::from_utf8(bytes) {
                return s;
            }
        }
    }
    label.to_string()
}
