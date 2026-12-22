use std::io::{self, ErrorKind};

use crate::wal::crc32;

use super::types::{
    MAX_INLINE_PAYLOAD, MAX_RECORD_TOTAL, REC_FLAG_PAYLOAD_CRC, REC_MAGIC, REC_VERSION,
    RECORD_HEADER_SIZE, RecordHeader, RecordLoc, SEG_MAGIC, SEG_VERSION, SEGMENT_DATA_START,
    SEGMENT_HEADER_SLOT, SEGMENT_SIZE, SegmentHeader,
};

pub(super) fn encode_segment_slot(h: &SegmentHeader) -> [u8; SEGMENT_HEADER_SLOT] {
    let mut slot = [0u8; SEGMENT_HEADER_SLOT];
    slot[0..8].copy_from_slice(&SEG_MAGIC);
    slot[8..12].copy_from_slice(&SEG_VERSION.to_le_bytes());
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

pub(super) fn decode_segment_slot(slot: &[u8]) -> Option<SegmentHeader> {
    if slot.len() < 60 || slot[0..8] != SEG_MAGIC {
        return None;
    }
    let version = u32::from_le_bytes(slot[8..12].try_into().ok()?);
    if version != SEG_VERSION {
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
    if h.committed_bytes < SEGMENT_DATA_START || h.committed_bytes > SEGMENT_SIZE as u64 {
        return None;
    }
    Some(h)
}

pub(super) fn build_record(
    kind: u16,
    data_id: u64,
    txn_id: u64,
    seq: u64,
    epoch: u32,
    payload: &[u8],
    payload_crc: bool,
) -> io::Result<Vec<u8>> {
    if payload.len() > MAX_INLINE_PAYLOAD {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!(
                "record payload too large: {} > {}",
                payload.len(),
                MAX_INLINE_PAYLOAD
            ),
        ));
    }
    let pad = (8 - ((RECORD_HEADER_SIZE + payload.len()) % 8)) % 8;
    let total = RECORD_HEADER_SIZE + payload.len() + pad;
    if total > MAX_RECORD_TOTAL {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            format!("record total too large: {total}"),
        ));
    }
    let mut out = vec![0u8; total];
    out[0..4].copy_from_slice(&REC_MAGIC);
    out[4..6].copy_from_slice(&REC_VERSION.to_le_bytes());
    out[6..8].copy_from_slice(&kind.to_le_bytes());
    let flags = if payload_crc { REC_FLAG_PAYLOAD_CRC } else { 0 };
    out[8..10].copy_from_slice(&flags.to_le_bytes());
    out[10..12].copy_from_slice(&(RECORD_HEADER_SIZE as u16).to_le_bytes());
    out[12..16].copy_from_slice(&(total as u32).to_le_bytes());
    out[16..24].copy_from_slice(&data_id.to_le_bytes());
    out[24..32].copy_from_slice(&txn_id.to_le_bytes());
    out[32..40].copy_from_slice(&seq.to_le_bytes());
    out[40..44].copy_from_slice(&epoch.to_le_bytes());
    out[44..48].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    let header_crc = crc32(&out[0..48]);
    out[48..52].copy_from_slice(&header_crc.to_le_bytes());
    let pcrc = if payload_crc { crc32(payload) } else { 0 };
    out[52..56].copy_from_slice(&pcrc.to_le_bytes());
    out[64..64 + payload.len()].copy_from_slice(payload);
    Ok(out)
}

pub(super) fn decode_record(bytes: &[u8]) -> io::Result<(RecordHeader, &[u8])> {
    if bytes.len() < RECORD_HEADER_SIZE {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "short record header",
        ));
    }
    if bytes[0..4] != REC_MAGIC {
        return Err(io::Error::new(ErrorKind::InvalidData, "bad record magic"));
    }
    let version = u16::from_le_bytes(bytes[4..6].try_into().unwrap());
    if version != REC_VERSION {
        return Err(io::Error::new(ErrorKind::InvalidData, "bad record version"));
    }
    let header_len = u16::from_le_bytes(bytes[10..12].try_into().unwrap()) as usize;
    if header_len != RECORD_HEADER_SIZE {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "bad record header len",
        ));
    }
    let stored_hcrc = u32::from_le_bytes(bytes[48..52].try_into().unwrap());
    if crc32(&bytes[0..48]) != stored_hcrc {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "record header crc mismatch",
        ));
    }
    let kind = u16::from_le_bytes(bytes[6..8].try_into().unwrap());
    let flags = u16::from_le_bytes(bytes[8..10].try_into().unwrap());
    let total_len = u32::from_le_bytes(bytes[12..16].try_into().unwrap()) as usize;
    if total_len != bytes.len() {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            format!("record total_len {total_len} != bytes {}", bytes.len()),
        ));
    }
    let data_id = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
    let txn_id = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
    let seq = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
    let epoch = u32::from_le_bytes(bytes[40..44].try_into().unwrap());
    let payload_len = u32::from_le_bytes(bytes[44..48].try_into().unwrap()) as usize;
    if RECORD_HEADER_SIZE + payload_len > total_len {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "record payload out of bounds",
        ));
    }
    let payload = &bytes[RECORD_HEADER_SIZE..RECORD_HEADER_SIZE + payload_len];
    if flags & REC_FLAG_PAYLOAD_CRC != 0 {
        let stored = u32::from_le_bytes(bytes[52..56].try_into().unwrap());
        if crc32(payload) != stored {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "record payload crc mismatch",
            ));
        }
    }
    Ok((
        RecordHeader {
            kind,
            flags,
            data_id,
            txn_id,
            seq,
            epoch,
            payload_len: payload_len as u32,
        },
        payload,
    ))
}

pub(super) fn encode_manifest(total_len: u32, locs: &[RecordLoc]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + locs.len() * 12);
    out.extend_from_slice(&total_len.to_le_bytes());
    out.extend_from_slice(&(locs.len() as u32).to_le_bytes());
    for l in locs {
        out.extend_from_slice(&l.to_bytes());
    }
    out
}

pub(super) fn decode_manifest(payload: &[u8]) -> io::Result<(u32, Vec<RecordLoc>)> {
    if payload.len() < 8 {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "short extent manifest",
        ));
    }
    let total_len = u32::from_le_bytes(payload[0..4].try_into().unwrap());
    let count = u32::from_le_bytes(payload[4..8].try_into().unwrap()) as usize;
    let need = 8 + count * 12;
    if payload.len() < need {
        return Err(io::Error::new(
            ErrorKind::InvalidData,
            "extent manifest truncated",
        ));
    }
    let mut locs = Vec::with_capacity(count);
    for i in 0..count {
        let off = 8 + i * 12;
        locs.push(RecordLoc::from_bytes(&payload[off..off + 12]));
    }
    Ok((total_len, locs))
}

pub(super) fn seg_file_name(id: u32) -> String {
    format!("seg_{id:08}.dat")
}
