use std::io::{self, ErrorKind};

use crate::file_at::FileAt;

use super::codec::{decode_manifest, decode_record, encode_manifest};
use super::store::SegmentStore;
use super::types::{
    MAX_INLINE_PAYLOAD, REC_KIND_EXTENT_DATA, REC_KIND_EXTENT_MANIFEST, REC_KIND_TOMBSTONE,
    REC_KIND_TXN_COMMIT, REC_KIND_VALUE, RECORD_HEADER_SIZE, RecordHeader, RecordLoc,
    SEGMENT_DATA_START,
};

impl SegmentStore {
    pub fn read_record(&self, loc: RecordLoc) -> io::Result<(RecordHeader, Vec<u8>)> {
        if loc.offset < SEGMENT_DATA_START as u32 || loc.len < RECORD_HEADER_SIZE as u16 {
            return Err(io::Error::new(
                ErrorKind::InvalidData,
                "record loc out of bounds",
            ));
        }
        let end = loc.offset as u64 + loc.len as u64;
        let mut buf = vec![0u8; loc.len as usize];
        if loc.segment_id == self.active_id {
            if end > self.pending_end {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "record beyond active segment end",
                ));
            }
            self.active_file
                .read_exact_at(&mut buf, loc.offset as u64)?;
        } else {
            let mut cache = self.inactive_cache.borrow_mut();
            let (file, header) = cache.get_or_open(&self.dir, loc.segment_id)?;
            let hdr =
                header.ok_or_else(|| io::Error::new(ErrorKind::NotFound, "segment not found"))?;
            if end > hdr.committed_bytes {
                return Err(io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "record beyond committed segment end",
                ));
            }
            file.read_exact_at(&mut buf, loc.offset as u64)?;
        }
        let (hdr, payload) = decode_record(&buf)?;
        Ok((hdr, payload.to_vec()))
    }

    pub fn read_kind_value(&self, loc: RecordLoc) -> io::Result<Option<Vec<u8>>> {
        let (hdr, payload) = self.read_record(loc)?;
        match hdr.kind {
            REC_KIND_VALUE => Ok(Some(payload)),
            REC_KIND_TOMBSTONE => Ok(None),
            REC_KIND_EXTENT_MANIFEST => {
                let (total_len, locs) = decode_manifest(&payload)?;
                let mut out = Vec::with_capacity(total_len as usize);
                for l in locs {
                    let (eh, ep) = self.read_record(l)?;
                    if eh.kind != REC_KIND_EXTENT_DATA {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            "extent manifest points to non-extent record",
                        ));
                    }
                    out.extend_from_slice(&ep);
                }
                if out.len() != total_len as usize {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!(
                            "extent total len mismatch: got {} expected {}",
                            out.len(),
                            total_len
                        ),
                    ));
                }
                Ok(Some(out))
            }
            REC_KIND_EXTENT_DATA => Err(io::Error::new(
                ErrorKind::InvalidData,
                "unexpected extent data record as value",
            )),
            REC_KIND_TXN_COMMIT => Ok(None),
            other => Err(io::Error::new(
                ErrorKind::InvalidData,
                format!("unknown record kind {other}"),
            )),
        }
    }

    pub fn write_value(
        &mut self,
        data_id: u64,
        txn_id: u64,
        seq: u64,
        value: &[u8],
        payload_crc: bool,
    ) -> io::Result<RecordLoc> {
        if value.len() <= MAX_INLINE_PAYLOAD {
            return self.append_record(REC_KIND_VALUE, data_id, txn_id, seq, value, payload_crc);
        }
        let mut locs = Vec::new();
        for chunk in value.chunks(MAX_INLINE_PAYLOAD) {
            let loc = self.append_record(
                REC_KIND_EXTENT_DATA,
                data_id,
                txn_id,
                seq,
                chunk,
                payload_crc,
            )?;
            locs.push(loc);
        }
        let manifest = encode_manifest(value.len() as u32, &locs);
        self.append_record(
            REC_KIND_EXTENT_MANIFEST,
            data_id,
            txn_id,
            seq,
            &manifest,
            payload_crc,
        )
    }

    pub fn scan_segment(&self, segment_id: u32) -> io::Result<Vec<(RecordLoc, RecordHeader)>> {
        let committed = if segment_id == self.active_id {
            self.committed_end
        } else {
            match self.segment_header(segment_id)? {
                Some(h) => h.committed_bytes,
                None => return Ok(Vec::new()),
            }
        };
        if committed <= SEGMENT_DATA_START {
            return Ok(Vec::new());
        }
        let mut data = vec![0u8; (committed - SEGMENT_DATA_START) as usize];
        if segment_id == self.active_id {
            self.active_file
                .read_exact_at(&mut data, SEGMENT_DATA_START)?;
        } else {
            let mut cache = self.inactive_cache.borrow_mut();
            let (file, _header) = cache.get_or_open(&self.dir, segment_id)?;
            file.read_exact_at(&mut data, SEGMENT_DATA_START)?;
        }
        let mut out = Vec::new();
        let mut off = 0usize;
        while off + RECORD_HEADER_SIZE <= data.len() {
            let total_len =
                match u32::from_le_bytes(data[off + 12..off + 16].try_into().unwrap()) as usize {
                    n if n >= RECORD_HEADER_SIZE && off + n <= data.len() => n,
                    _ => break,
                };
            let rec = &data[off..off + total_len];
            match decode_record(rec) {
                Ok((hdr, _)) => {
                    out.push((
                        RecordLoc {
                            segment_id,
                            offset: (SEGMENT_DATA_START as usize + off) as u32,
                            len: total_len as u16,
                            flags: 0,
                        },
                        hdr,
                    ));
                    off += total_len;
                }
                Err(_) => break,
            }
        }
        Ok(out)
    }

    pub(super) fn delete_segment_file(&self, segment_id: u32) -> io::Result<()> {
        self.inactive_cache.borrow_mut().remove(segment_id);
        let p = self.segment_path(segment_id);
        match std::fs::remove_file(&p) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }
}
