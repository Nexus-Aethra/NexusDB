use std::cell::RefCell;
use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use crate::file_at::FileAt;

use super::cache::InactiveSegmentCache;
use super::codec::{build_record, encode_segment_slot, seg_file_name};
use super::helpers::{create_segment_file, list_segment_ids, read_best_header};
use super::types::{
    RecordLoc, SEGMENT_DATA_START, SEGMENT_HEADER_SLOT, SEGMENT_SIZE, SegmentHeader,
};

pub struct SegmentStore {
    pub(super) dir: PathBuf,
    pub(super) active_id: u32,
    pub(super) active_file: File,
    pub(super) committed_end: u64,
    pub(super) pending_end: u64,
    pub(super) record_count: u64,
    pub(super) max_lsn: u64,
    pub(super) header_seq: u64,
    pub(super) epoch: u64,
    pub(super) next_segment_id: u32,
    pub(super) inactive_cache: RefCell<InactiveSegmentCache>,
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

    pub(super) fn current_header(&self) -> SegmentHeader {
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

    pub(super) fn rotate(&mut self) -> io::Result<()> {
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

    pub(super) fn segment_path(&self, segment_id: u32) -> PathBuf {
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
}
