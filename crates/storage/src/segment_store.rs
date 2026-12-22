//! Append-only segment store for immutable data records (Phase 1).
//!
//! Segment file layout:
//! - 0..4096      header slot A
//! - 4096..8192   header slot B
//! - 8192..       appended records (8-byte aligned)
//!
//! Header slots alternate by `header_sequence` parity. Data is fsynced before
//! the header slot is written (data-before-header commit ordering).

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use crate::file_at::FileAt;
use crate::handle_table::{HANDLE_ALIVE, HANDLE_TOMBSTONE, HandleTable};
use crate::wal::crc32;

pub const SEGMENT_SIZE: usize = 8 * 1024 * 1024;
pub const SEGMENT_HEADER_SLOT: usize = 4096;
pub const SEGMENT_DATA_START: u64 = 8192;
pub const RECORD_HEADER_SIZE: usize = 64;
pub const MAX_INLINE_PAYLOAD: usize = 60 * 1024;
pub const MAX_RECORD_TOTAL: usize = u16::MAX as usize;

const SEG_MAGIC: [u8; 8] = *b"NXSEG001";
const SEG_VERSION: u32 = 1;
const REC_MAGIC: [u8; 4] = *b"NXR1";
const REC_VERSION: u16 = 1;

pub const REC_KIND_VALUE: u16 = 1;
pub const REC_KIND_TOMBSTONE: u16 = 2;
pub const REC_KIND_EXTENT_MANIFEST: u16 = 3;
pub const REC_KIND_EXTENT_DATA: u16 = 4;
pub const REC_KIND_TXN_COMMIT: u16 = 5;
pub const REC_FLAG_PAYLOAD_CRC: u16 = 1;
const MAX_CACHED_INACTIVE_SEGMENTS: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct RecordLoc {
    pub segment_id: u32,
    pub offset: u32,
    pub len: u16,
    pub flags: u16,
}

impl RecordLoc {
    pub fn to_bytes(&self) -> [u8; 12] {
        let mut b = [0u8; 12];
        b[0..4].copy_from_slice(&self.segment_id.to_le_bytes());
        b[4..8].copy_from_slice(&self.offset.to_le_bytes());
        b[8..10].copy_from_slice(&self.len.to_le_bytes());
        b[10..12].copy_from_slice(&self.flags.to_le_bytes());
        b
    }
    pub fn from_bytes(b: &[u8]) -> Self {
        Self {
            segment_id: u32::from_le_bytes(b[0..4].try_into().unwrap()),
            offset: u32::from_le_bytes(b[4..8].try_into().unwrap()),
            len: u16::from_le_bytes(b[8..10].try_into().unwrap()),
            flags: u16::from_le_bytes(b[10..12].try_into().unwrap()),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordHeader {
    pub kind: u16,
    pub flags: u16,
    pub data_id: u64,
    pub txn_id: u64,
    pub seq: u64,
    pub epoch: u32,
    pub payload_len: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct SegmentHeader {
    pub allocation_epoch: u64,
    pub writer_id: u32,
    pub committed_bytes: u64,
    pub record_count: u64,
    pub max_lsn: u64,
    pub header_sequence: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GcStats {
    pub segments_removed: u64,
    pub segments_compacted: u64,
    pub records_moved: u64,
    pub bytes_reclaimed: u64,
}

fn encode_segment_slot(h: &SegmentHeader) -> [u8; SEGMENT_HEADER_SLOT] {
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

fn decode_segment_slot(slot: &[u8]) -> Option<SegmentHeader> {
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

fn build_record(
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

fn decode_record(bytes: &[u8]) -> io::Result<(RecordHeader, &[u8])> {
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

fn encode_manifest(total_len: u32, locs: &[RecordLoc]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + locs.len() * 12);
    out.extend_from_slice(&total_len.to_le_bytes());
    out.extend_from_slice(&(locs.len() as u32).to_le_bytes());
    for l in locs {
        out.extend_from_slice(&l.to_bytes());
    }
    out
}

fn decode_manifest(payload: &[u8]) -> io::Result<(u32, Vec<RecordLoc>)> {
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

fn seg_file_name(id: u32) -> String {
    format!("seg_{id:08}.dat")
}

struct CachedInactiveSegment {
    file: std::rc::Rc<File>,
    header: Option<SegmentHeader>,
    last_used: u64,
}

#[derive(Default)]
struct InactiveSegmentCache {
    entries: HashMap<u32, CachedInactiveSegment>,
    clock: u64,
    #[cfg(test)]
    open_count: u64,
}

impl InactiveSegmentCache {
    fn get_or_open(
        &mut self,
        dir: &Path,
        segment_id: u32,
    ) -> io::Result<(std::rc::Rc<File>, Option<SegmentHeader>)> {
        self.clock = self.clock.wrapping_add(1);
        if let Some(entry) = self.entries.get_mut(&segment_id) {
            entry.last_used = self.clock;
            return Ok((std::rc::Rc::clone(&entry.file), entry.header));
        }

        let file = std::rc::Rc::new(File::open(dir.join(seg_file_name(segment_id)))?);
        let header = read_best_header(file.as_ref())?;
        if self.entries.len() >= MAX_CACHED_INACTIVE_SEGMENTS
            && let Some((&oldest_id, _)) =
                self.entries.iter().min_by_key(|(_, entry)| entry.last_used)
        {
            self.entries.remove(&oldest_id);
        }
        #[cfg(test)]
        {
            self.open_count += 1;
        }
        self.entries.insert(
            segment_id,
            CachedInactiveSegment {
                file,
                header,
                last_used: self.clock,
            },
        );
        Ok((
            std::rc::Rc::clone(&self.entries.get(&segment_id).unwrap().file),
            self.entries.get(&segment_id).unwrap().header,
        ))
    }

    fn remove(&mut self, segment_id: u32) {
        self.entries.remove(&segment_id);
    }
}

pub struct SegmentStore {
    dir: PathBuf,
    active_id: u32,
    active_file: File,
    committed_end: u64,
    pending_end: u64,
    record_count: u64,
    max_lsn: u64,
    header_seq: u64,
    epoch: u64,
    next_segment_id: u32,
    inactive_cache: RefCell<InactiveSegmentCache>,
}

impl SegmentStore {
    pub fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let ids = list_segment_ids(dir)?;
        if ids.is_empty() {
            let active_file = create_segment_file(dir, 1, 1)?;
            let committed_end = SEGMENT_DATA_START;
            return Ok(Self {
                dir: dir.to_path_buf(),
                active_id: 1,
                active_file,
                committed_end,
                pending_end: committed_end,
                record_count: 0,
                max_lsn: 0,
                header_seq: 1,
                epoch: 1,
                next_segment_id: 2,
                inactive_cache: RefCell::new(InactiveSegmentCache::default()),
            });
        }
        let active_id = *ids.last().unwrap();
        let path = dir.join(seg_file_name(active_id));
        let active_file = OpenOptions::new().read(true).write(true).open(&path)?;
        let hdr = read_best_header(&active_file)?.ok_or_else(|| {
            io::Error::new(ErrorKind::InvalidData, "active segment header invalid")
        })?;
        let committed_end = hdr.committed_bytes;
        Ok(Self {
            dir: dir.to_path_buf(),
            active_id,
            active_file,
            committed_end,
            pending_end: committed_end,
            record_count: hdr.record_count,
            max_lsn: hdr.max_lsn,
            header_seq: hdr.header_sequence,
            epoch: hdr.allocation_epoch,
            next_segment_id: active_id + 1,
            inactive_cache: RefCell::new(InactiveSegmentCache::default()),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
    pub fn active_id(&self) -> u32 {
        self.active_id
    }
    pub fn committed_end(&self) -> u64 {
        self.committed_end
    }
    pub fn pending_end(&self) -> u64 {
        self.pending_end
    }
    pub fn segment_count(&self) -> usize {
        list_segment_ids(&self.dir).map(|v| v.len()).unwrap_or(0)
    }

    fn current_header(&self) -> SegmentHeader {
        SegmentHeader {
            allocation_epoch: self.epoch,
            writer_id: 0,
            committed_bytes: self.committed_end,
            record_count: self.record_count,
            max_lsn: self.max_lsn,
            header_sequence: self.header_seq,
        }
    }

    /// Force-rotate to a fresh active segment (commits current segment first).
    pub fn rotate_segment(&mut self) -> io::Result<()> {
        self.rotate()
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.commit()?;
        let new_id = self.next_segment_id;
        self.next_segment_id += 1;
        self.epoch += 1;
        self.active_file = create_segment_file(&self.dir, new_id, self.epoch)?;
        self.active_id = new_id;
        self.committed_end = SEGMENT_DATA_START;
        self.pending_end = SEGMENT_DATA_START;
        self.record_count = 0;
        self.max_lsn = 0;
        self.header_seq = 1;
        Ok(())
    }

    pub fn append_record(
        &mut self,
        kind: u16,
        data_id: u64,
        txn_id: u64,
        seq: u64,
        payload: &[u8],
        payload_crc: bool,
    ) -> io::Result<RecordLoc> {
        let rec = build_record(
            kind,
            data_id,
            txn_id,
            seq,
            self.epoch as u32,
            payload,
            payload_crc,
        )?;
        if self.pending_end as usize + rec.len() > SEGMENT_SIZE {
            self.rotate()?;
        }
        let offset = self.pending_end as u32;
        self.active_file.write_all_at(&rec, self.pending_end)?;
        self.pending_end += rec.len() as u64;
        self.record_count += 1;
        self.max_lsn = self.max_lsn.max(seq);
        Ok(RecordLoc {
            segment_id: self.active_id,
            offset,
            len: rec.len() as u16,
            flags: 0,
        })
    }

    /// Commit active segment data: fsync data, then write alternating header slot.
    pub fn commit(&mut self) -> io::Result<()> {
        if self.pending_end <= self.committed_end {
            return Ok(());
        }
        self.active_file.sync_data()?;
        self.committed_end = self.pending_end;
        self.header_seq += 1;
        let hdr = self.current_header();
        let slot = encode_segment_slot(&hdr);
        let slot_idx = if self.header_seq % 2 == 1 { 0 } else { 1 };
        self.active_file
            .write_all_at(&slot, slot_idx as u64 * SEGMENT_HEADER_SLOT as u64)?;
        self.active_file.sync_data()?;
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.commit()
    }

    /// True when all appended records are covered by a committed header slot.
    pub fn is_clean(&self) -> bool {
        self.pending_end <= self.committed_end
    }

    /// Sum of `committed_bytes` across every segment file in the store.
    pub fn total_committed_bytes(&self) -> io::Result<u64> {
        let mut sum = 0u64;
        for id in list_segment_ids(self.dir())? {
            if let Some(h) = self.segment_header(id)? {
                sum = sum.saturating_add(h.committed_bytes);
            }
        }
        Ok(sum)
    }

    /// Sum of committed record counts across every segment file.
    pub fn total_record_count(&self) -> io::Result<u64> {
        let mut sum = 0u64;
        for id in list_segment_ids(self.dir())? {
            if let Some(h) = self.segment_header(id)? {
                sum = sum.saturating_add(h.record_count);
            }
        }
        Ok(sum)
    }

    fn segment_path(&self, segment_id: u32) -> PathBuf {
        self.dir.join(seg_file_name(segment_id))
    }

    pub fn segment_header(&self, segment_id: u32) -> io::Result<Option<SegmentHeader>> {
        if segment_id == self.active_id {
            return Ok(Some(self.current_header()));
        }
        let mut cache = self.inactive_cache.borrow_mut();
        match cache.get_or_open(&self.dir, segment_id) {
            Ok((_file, header)) => Ok(header),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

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

    fn delete_segment_file(&self, segment_id: u32) -> io::Result<()> {
        self.inactive_cache.borrow_mut().remove(segment_id);
        let p = self.segment_path(segment_id);
        match std::fs::remove_file(&p) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Simple segment GC: remove fully-dead segments, compact segments with
    /// live bytes <= 50%. Relocates live records into the active segment and
    /// CAS-updates handle entries before deleting the source file.
    pub fn gc(&mut self, handles: &mut HandleTable) -> io::Result<GcStats> {
        let mut stats = GcStats::default();
        let ids = list_segment_ids(&self.dir)?;
        let active = self.active_id;

        // Build live loc set from handle entries + manifest-referenced extents.
        let live_entries = handles.collect_live()?;
        let mut live_locs: HashSet<(u32, u32)> = HashSet::new();
        let mut cross_segment_extents: HashSet<u32> = HashSet::new();
        for (_, e) in &live_entries {
            if e.flags() != HANDLE_ALIVE && e.flags() != HANDLE_TOMBSTONE {
                continue;
            }
            let loc = e.loc();
            live_locs.insert((loc.segment_id, loc.offset));
            if e.flags() == HANDLE_ALIVE
                && let Ok((hdr, payload)) = self.read_record(loc)
                && hdr.kind == REC_KIND_EXTENT_MANIFEST
                && let Ok((_, ext_locs)) = decode_manifest(&payload)
            {
                for el in ext_locs {
                    live_locs.insert((el.segment_id, el.offset));
                    if el.segment_id != loc.segment_id {
                        cross_segment_extents.insert(el.segment_id);
                    }
                }
            }
        }

        for seg_id in ids {
            if seg_id == active {
                continue;
            }
            let records = self.scan_segment(seg_id)?;
            if records.is_empty() {
                self.delete_segment_file(seg_id)?;
                stats.segments_removed += 1;
                continue;
            }
            let total_bytes: u64 = records.iter().map(|(l, _)| l.len as u64).sum();
            let live_bytes: u64 = records
                .iter()
                .filter(|(l, _)| live_locs.contains(&(l.segment_id, l.offset)))
                .map(|(l, _)| l.len as u64)
                .sum();
            if live_bytes == 0 {
                self.delete_segment_file(seg_id)?;
                stats.segments_removed += 1;
                stats.bytes_reclaimed += total_bytes;
                continue;
            }
            if live_bytes * 2 > total_bytes {
                continue;
            }
            if cross_segment_extents.contains(&seg_id) {
                // Phase 1: avoid moving extents referenced by manifests in
                // other segments; leave segment for a later GC pass.
                continue;
            }
            // Compact live records into active segment.
            let mut moved = 0u64;
            for (loc, hdr) in records {
                if !live_locs.contains(&(loc.segment_id, loc.offset)) {
                    continue;
                }
                let (_, payload) = self.read_record(loc)?;
                let payload_crc = hdr.flags & REC_FLAG_PAYLOAD_CRC != 0;
                match hdr.kind {
                    REC_KIND_EXTENT_DATA => {
                        // Extents are copied when their manifest is processed.
                        continue;
                    }
                    REC_KIND_EXTENT_MANIFEST => {
                        let (total_len, ext_locs) = decode_manifest(&payload)?;
                        let mut new_ext_locs = Vec::with_capacity(ext_locs.len());
                        for el in ext_locs {
                            if el.segment_id == seg_id {
                                let (eh, ep) = self.read_record(el)?;
                                if eh.kind != REC_KIND_EXTENT_DATA {
                                    return Err(io::Error::new(
                                        ErrorKind::InvalidData,
                                        "bad extent loc in manifest",
                                    ));
                                }
                                let new_el = self.append_record(
                                    REC_KIND_EXTENT_DATA,
                                    hdr.data_id,
                                    hdr.txn_id,
                                    hdr.seq,
                                    &ep,
                                    payload_crc,
                                )?;
                                new_ext_locs.push(new_el);
                                moved += 1;
                            } else {
                                new_ext_locs.push(el);
                            }
                        }
                        let new_manifest = encode_manifest(total_len, &new_ext_locs);
                        let new_loc = self.append_record(
                            REC_KIND_EXTENT_MANIFEST,
                            hdr.data_id,
                            hdr.txn_id,
                            hdr.seq,
                            &new_manifest,
                            payload_crc,
                        )?;
                        handles.cas_update_loc(hdr.data_id, loc, new_loc)?;
                        moved += 1;
                    }
                    _ => {
                        let new_loc = self.append_record(
                            hdr.kind,
                            hdr.data_id,
                            hdr.txn_id,
                            hdr.seq,
                            &payload,
                            payload_crc,
                        )?;
                        handles.cas_update_loc(hdr.data_id, loc, new_loc)?;
                        moved += 1;
                    }
                }
            }
            // Make relocated records and handle mappings durable before unlink.
            self.commit()?;
            handles.sync()?;
            self.delete_segment_file(seg_id)?;
            stats.segments_compacted += 1;
            stats.records_moved += moved;
            stats.bytes_reclaimed += total_bytes.saturating_sub(live_bytes);
        }
        Ok(stats)
    }
}

fn create_segment_file(dir: &Path, id: u32, epoch: u64) -> io::Result<File> {
    let path = dir.join(seg_file_name(id));
    let f = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)?;
    let hdr = SegmentHeader {
        allocation_epoch: epoch,
        writer_id: 0,
        committed_bytes: SEGMENT_DATA_START,
        record_count: 0,
        max_lsn: 0,
        header_sequence: 1,
    };
    let slot = encode_segment_slot(&hdr);
    f.write_all_at(&slot, 0)?;
    f.set_len(SEGMENT_DATA_START)?;
    f.sync_data()?;
    Ok(f)
}

fn read_best_header(f: &File) -> io::Result<Option<SegmentHeader>> {
    let mut best: Option<SegmentHeader> = None;
    for slot_idx in 0..2u64 {
        let mut buf = [0u8; 60];
        match f.read_exact_at(&mut buf, slot_idx * SEGMENT_HEADER_SLOT as u64) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => continue,
            Err(e) => return Err(e),
        }
        if let Some(h) = decode_segment_slot(&buf) {
            let better = match &best {
                None => true,
                Some(b) => {
                    (h.allocation_epoch, h.header_sequence)
                        > (b.allocation_epoch, b.header_sequence)
                }
            };
            if better {
                best = Some(h);
            }
        }
    }
    Ok(best)
}

pub fn list_segment_ids(dir: &Path) -> io::Result<Vec<u32>> {
    let mut out = Vec::new();
    let rd = match std::fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(e),
    };
    for ent in rd {
        let ent = ent?;
        let name = ent.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(rest) = name
            .strip_prefix("seg_")
            .and_then(|s| s.strip_suffix(".dat"))
        else {
            continue;
        };
        if let Ok(id) = rest.parse::<u32>() {
            out.push(id);
        }
    }
    out.sort_unstable();
    Ok(out)
}

/// Small helper used by tests and debugging: current committed header view.
pub fn header_summary(store: &SegmentStore) -> HashMap<u32, u64> {
    let mut out = HashMap::new();
    if let Ok(ids) = list_segment_ids(&store.dir) {
        for id in ids {
            if let Ok(Some(h)) = store.segment_header(id) {
                out.insert(id, h.committed_bytes);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn payload(seed: u8, len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    #[test]
    fn record_roundtrip_and_crc() {
        let rec = build_record(REC_KIND_VALUE, 7, 0, 1, 1, b"hello", true).unwrap();
        let (hdr, payload) = decode_record(&rec).unwrap();
        assert_eq!(hdr.kind, REC_KIND_VALUE);
        assert_eq!(hdr.data_id, 7);
        assert_eq!(hdr.seq, 1);
        assert_eq!(payload, b"hello");
        let mut bad = rec.clone();
        bad[64] ^= 0xFF;
        assert!(decode_record(&bad).is_err(), "payload crc must detect flip");
    }

    #[test]
    fn append_read_and_reopen_committed() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("segments");
        let loc;
        {
            let mut s = SegmentStore::open(&dir).unwrap();
            let v = payload(0x11, 1024);
            loc = s.write_value(1, 0, 1, &v, false).unwrap();
            let got = s.read_kind_value(loc).unwrap().unwrap();
            assert_eq!(got, v);
            s.sync().unwrap();
        }
        let s2 = SegmentStore::open(&dir).unwrap();
        let got = s2.read_kind_value(loc).unwrap().unwrap();
        assert_eq!(got, payload(0x11, 1024));
        assert_eq!(s2.active_id(), 1);
    }

    #[test]
    fn inactive_segment_reads_reuse_cached_file() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("segments");
        let mut s = SegmentStore::open(&dir).unwrap();
        let loc = s.write_value(42, 0, 1, b"cached", false).unwrap();
        s.sync().unwrap();
        s.rotate_segment().unwrap();

        assert_eq!(s.inactive_cache.borrow().open_count, 0);
        assert_eq!(s.read_kind_value(loc).unwrap(), Some(b"cached".to_vec()));
        assert_eq!(s.inactive_cache.borrow().open_count, 1);
        assert!(s.segment_header(loc.segment_id).unwrap().is_some());
        assert_eq!(s.scan_segment(loc.segment_id).unwrap().len(), 1);
        let (hdr, value) = s.read_record(loc).unwrap();
        assert_eq!(hdr.kind, REC_KIND_VALUE);
        assert_eq!(value.as_slice(), b"cached");
        assert_eq!(s.inactive_cache.borrow().open_count, 1);
        assert_eq!(s.inactive_cache.borrow().entries.len(), 1);
    }

    #[test]
    fn uncommitted_tail_ignored_after_reopen() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("segments");
        let committed_loc;
        let uncommitted_loc;
        {
            let mut s = SegmentStore::open(&dir).unwrap();
            committed_loc = s.write_value(1, 0, 1, b"committed", false).unwrap();
            s.sync().unwrap();
            uncommitted_loc = s.write_value(2, 0, 2, b"uncommitted", false).unwrap();
            // no sync / no header commit
        }
        let s2 = SegmentStore::open(&dir).unwrap();
        assert!(s2.read_kind_value(committed_loc).unwrap().is_some());
        assert!(
            s2.read_kind_value(uncommitted_loc).is_err(),
            "uncommitted record must not be visible after reopen"
        );
    }

    #[test]
    fn extent_large_value_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = SegmentStore::open(tmp.path()).unwrap();
        let v = payload(0x22, MAX_INLINE_PAYLOAD * 2 + 123);
        let loc = s.write_value(9, 0, 5, &v, true).unwrap();
        let (hdr, _) = s.read_record(loc).unwrap();
        assert_eq!(hdr.kind, REC_KIND_EXTENT_MANIFEST);
        let got = s.read_kind_value(loc).unwrap().unwrap();
        assert_eq!(got, v);
    }

    #[test]
    fn gc_removes_dead_segment_and_compacts_live() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("segments");
        let mut handles = HandleTable::open(tmp.path()).unwrap();
        let mut s = SegmentStore::open(&dir).unwrap();
        // Fill segment 1 with values, commit, then rotate to segment 2.
        let mut locs = Vec::new();
        for i in 0..8u64 {
            let id = handles.alloc().unwrap();
            let loc = s
                .write_value(id, 0, i + 1, &payload(i as u8, 2048), false)
                .unwrap();
            handles.put(id, loc, i + 1).unwrap();
            locs.push((id, loc));
        }
        s.sync().unwrap();
        // Rotate so segment 1 is immutable / non-active, then write a record
        // into the new active segment.
        s.rotate_segment().unwrap();
        let id_live = handles.alloc().unwrap();
        let loc_live = s.write_value(id_live, 0, 100, b"active", false).unwrap();
        handles.put(id_live, loc_live, 100).unwrap();
        // Free all but one handle from segment 1.
        for &(id, _) in &locs[1..] {
            handles.free(id).unwrap();
        }
        let cached_loc = handles.lookup(locs[0].0).unwrap().unwrap().loc();
        assert_eq!(
            s.read_kind_value(cached_loc).unwrap(),
            Some(payload(0, 2048))
        );
        assert!(s.inactive_cache.borrow().entries.contains_key(&1));
        let stats = s.gc(&mut handles).unwrap();
        assert!(stats.segments_compacted >= 1 || stats.segments_removed >= 1);
        assert!(
            !list_segment_ids(&dir).unwrap().contains(&1),
            "segment 1 reclaimed"
        );
        assert!(!s.inactive_cache.borrow().entries.contains_key(&1));
        let got = s
            .read_kind_value(handles.lookup(locs[0].0).unwrap().unwrap().loc())
            .unwrap()
            .unwrap();
        assert_eq!(got, payload(0, 2048));
    }
}
