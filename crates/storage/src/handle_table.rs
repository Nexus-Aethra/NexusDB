//! Handle table: `data_id -> RecordLoc` mapping for the segment data store.
//!
//! Layout (Phase 1):
//! - Base: sparse 4 KiB pages, 32 B page header + 254 × 16 B entries.
//! - Delta log: append-only 32 B records, last-write-wins replay.
//! - Meta: 16 B high-water (`next_id`) file written on merge.
//!
//! Entry (16 B):
//! - packed `loc` u64: `segment_id(20) | offset(24) | len(16) | flags(4)`
//! - `seq` u64 (monotonic logical sequence, also serves as generation)
//! - flags: 0 = free, 1 = alive, 2 = tombstone.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use crate::file_at::FileAt;
use crate::segment_store::RecordLoc;
use crate::wal::crc32;

pub const HANDLE_PAGE_SIZE: usize = 4096;
pub const HANDLE_PAGE_HEADER: usize = 32;
pub const HANDLE_ENTRY_SIZE: usize = 16;
pub const HANDLE_SLOTS_PER_PAGE: usize =
    (HANDLE_PAGE_SIZE - HANDLE_PAGE_HEADER) / HANDLE_ENTRY_SIZE; // 254
pub const HANDLE_LOG_RECORD_SIZE: usize = 32;
/// Merge threshold for the delta log (Phase 1: explicit sync/merge also works).
pub const HANDLE_LOG_MERGE_THRESHOLD: u64 = 64 * 1024 * 1024;

pub const HANDLE_FREE: u16 = 0;
pub const HANDLE_ALIVE: u16 = 1;
pub const HANDLE_TOMBSTONE: u16 = 2;

const PAGE_MAGIC: [u8; 4] = *b"NXHT";
const PAGE_VERSION: u32 = 1;
const META_MAGIC: u32 = 0x4E58_484D; // "NXHM"
const META_SIZE: usize = 16;

// Packed loc bit layout.
const FLAGS_MASK: u64 = 0xF;
const LEN_SHIFT: u32 = 4;
const OFFSET_SHIFT: u32 = 20;
const SEG_SHIFT: u32 = 44;
const LEN_MASK: u64 = 0xFFFF;
const OFFSET_MASK: u64 = 0xFF_FFFF; // 24 bits
const SEG_MASK: u64 = 0xF_FFFF; // 20 bits

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct HandleEntry {
    /// Packed physical location + flags.
    loc: u64,
    pub seq: u64,
}

impl HandleEntry {
    fn pack(segment_id: u32, offset: u32, len: u16, flags: u16) -> u64 {
        ((segment_id as u64 & SEG_MASK) << SEG_SHIFT)
            | ((offset as u64 & OFFSET_MASK) << OFFSET_SHIFT)
            | ((len as u64 & LEN_MASK) << LEN_SHIFT)
            | (flags as u64 & FLAGS_MASK)
    }

    pub fn free(seq: u64) -> Self {
        Self {
            loc: Self::pack(0, 0, 0, HANDLE_FREE),
            seq,
        }
    }

    pub fn alive(loc: RecordLoc, seq: u64) -> Self {
        Self {
            loc: Self::pack(loc.segment_id, loc.offset, loc.len, HANDLE_ALIVE),
            seq,
        }
    }

    pub fn tombstone(loc: RecordLoc, seq: u64) -> Self {
        Self {
            loc: Self::pack(loc.segment_id, loc.offset, loc.len, HANDLE_TOMBSTONE),
            seq,
        }
    }

    pub fn segment_id(&self) -> u32 {
        ((self.loc >> SEG_SHIFT) & SEG_MASK) as u32
    }
    pub fn offset(&self) -> u32 {
        ((self.loc >> OFFSET_SHIFT) & OFFSET_MASK) as u32
    }
    pub fn len(&self) -> u16 {
        ((self.loc >> LEN_SHIFT) & LEN_MASK) as u16
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn flags(&self) -> u16 {
        (self.loc & FLAGS_MASK) as u16
    }
    pub fn loc(&self) -> RecordLoc {
        RecordLoc {
            segment_id: self.segment_id(),
            offset: self.offset(),
            len: self.len(),
            flags: 0,
        }
    }

    pub fn is_free(&self) -> bool {
        self.flags() == HANDLE_FREE
    }
    pub fn is_alive(&self) -> bool {
        self.flags() == HANDLE_ALIVE
    }
    pub fn is_tombstone(&self) -> bool {
        self.flags() == HANDLE_TOMBSTONE
    }

    pub fn to_bytes(&self) -> [u8; HANDLE_ENTRY_SIZE] {
        let mut b = [0u8; HANDLE_ENTRY_SIZE];
        b[0..8].copy_from_slice(&self.loc.to_le_bytes());
        b[8..16].copy_from_slice(&self.seq.to_le_bytes());
        b
    }

    pub fn from_bytes(b: &[u8]) -> Self {
        Self {
            loc: u64::from_le_bytes(b[0..8].try_into().unwrap()),
            seq: u64::from_le_bytes(b[8..16].try_into().unwrap()),
        }
    }
}

pub struct HandleTable {
    dir: PathBuf,
    base: File,
    log: File,
    meta: File,
    log_end: u64,
    next_id: u64,
    max_seq: u64,
    overlay: HashMap<u64, HandleEntry>,
    free_list: Vec<u64>,
    cache: HashMap<u32, Box<[u8; HANDLE_PAGE_SIZE]>>,
}

impl HandleTable {
    pub fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let base = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("handle.base"))?;
        let log = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("handle.log"))?;
        let meta = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("handle.meta"))?;

        let mut table = Self {
            dir: dir.to_path_buf(),
            base,
            log,
            meta,
            log_end: 0,
            next_id: 1,
            max_seq: 0,
            overlay: HashMap::new(),
            free_list: Vec::new(),
            cache: HashMap::new(),
        };
        table.recover()?;
        Ok(table)
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn recover(&mut self) -> io::Result<()> {
        // 1. Replay delta log into overlay (idempotent, torn tail truncated).
        let log_len = self.log.metadata()?.len();
        if log_len > 0 {
            let mut data = vec![0u8; log_len as usize];
            let _ = self.log.read_exact_at(&mut data, 0);
            let mut valid = 0usize;
            let mut max_id = 0u64;
            while valid + HANDLE_LOG_RECORD_SIZE <= data.len() {
                let rec = &data[valid..valid + HANDLE_LOG_RECORD_SIZE];
                let id = u64::from_le_bytes(rec[0..8].try_into().unwrap());
                let entry = HandleEntry::from_bytes(&rec[8..24]);
                let crc = u32::from_le_bytes(rec[28..32].try_into().unwrap());
                if crc32(&rec[0..28]) != crc {
                    break;
                }
                self.overlay.insert(id, entry);
                max_id = max_id.max(id);
                self.max_seq = self.max_seq.max(entry.seq);
                valid += HANDLE_LOG_RECORD_SIZE;
            }
            if valid < data.len() {
                self.log.set_len(valid as u64)?;
                self.log.sync_data()?;
            }
            self.log_end = valid as u64;
            self.next_id = self.next_id.max(max_id + 1);
        }

        // 2. Load meta high-water if valid.
        let meta_len = self.meta.metadata()?.len();
        if meta_len >= META_SIZE as u64 {
            let mut mb = [0u8; META_SIZE];
            let _ = self.meta.read_exact_at(&mut mb, 0);
            let next_id = u64::from_le_bytes(mb[0..8].try_into().unwrap());
            let stored_crc = u32::from_le_bytes(mb[8..12].try_into().unwrap());
            let magic = u32::from_le_bytes(mb[12..16].try_into().unwrap());
            if magic == META_MAGIC && crc32(&mb[0..8]) == stored_crc {
                self.next_id = self.next_id.max(next_id);
            }
        }

        // 3. Scan base pages to discover max id / max seq and rebuild free list.
        let base_len = self.base.metadata()?.len();
        let base_pages = base_len.div_ceil(HANDLE_PAGE_SIZE as u64) as u32;
        let mut max_id = self.next_id.saturating_sub(1);
        let mut page_buf = [0u8; HANDLE_PAGE_SIZE];
        for page_id in 0..base_pages {
            if let Ok(()) = self
                .base
                .read_exact_at(&mut page_buf, page_id as u64 * HANDLE_PAGE_SIZE as u64)
            {
                if page_buf[0..4] != PAGE_MAGIC {
                    continue;
                }
                for slot in 0..HANDLE_SLOTS_PER_PAGE {
                    let off = HANDLE_PAGE_HEADER + slot * HANDLE_ENTRY_SIZE;
                    let e = HandleEntry::from_bytes(&page_buf[off..off + HANDLE_ENTRY_SIZE]);
                    if e.flags() != HANDLE_FREE {
                        let id = page_id as u64 * HANDLE_SLOTS_PER_PAGE as u64 + slot as u64;
                        max_id = max_id.max(id);
                        self.max_seq = self.max_seq.max(e.seq);
                    }
                }
            }
        }
        self.next_id = self.next_id.max(max_id + 1);

        // Rebuild free list: every id < next_id whose effective entry is free.
        let mut free_ids: Vec<u64> = Vec::new();
        let pages = self.next_id.div_ceil(HANDLE_SLOTS_PER_PAGE as u64) as u32;
        for page_id in 0..pages {
            let page = self.read_page(page_id)?;
            for slot in 0..HANDLE_SLOTS_PER_PAGE {
                let id = page_id as u64 * HANDLE_SLOTS_PER_PAGE as u64 + slot as u64;
                if id == 0 {
                    continue; // data_id 0 is reserved as the missing/invalid sentinel.
                }
                if id >= self.next_id {
                    break;
                }
                let e = if let Some(ov) = self.overlay.get(&id) {
                    *ov
                } else {
                    let off = HANDLE_PAGE_HEADER + slot * HANDLE_ENTRY_SIZE;
                    HandleEntry::from_bytes(&page[off..off + HANDLE_ENTRY_SIZE])
                };
                if e.flags() == HANDLE_FREE {
                    free_ids.push(id);
                }
            }
        }
        self.free_list = free_ids;
        Ok(())
    }

    fn read_page(&mut self, page_id: u32) -> io::Result<Box<[u8; HANDLE_PAGE_SIZE]>> {
        if let Some(p) = self.cache.get(&page_id) {
            return Ok(p.clone());
        }
        let mut buf: Box<[u8; HANDLE_PAGE_SIZE]> = vec![0u8; HANDLE_PAGE_SIZE]
            .into_boxed_slice()
            .try_into()
            .map_err(|_| io::Error::other("handle page alloc"))?;
        match self
            .base
            .read_exact_at(&mut buf[..], page_id as u64 * HANDLE_PAGE_SIZE as u64)
        {
            Ok(()) => {
                if buf[0..4] == [0u8; 4] {
                    // Sparse hole / never-written page: all zero is an empty page.
                } else if buf[0..4] != PAGE_MAGIC {
                    return Err(io::Error::new(
                        ErrorKind::InvalidData,
                        format!("handle base page {page_id} bad magic"),
                    ));
                } else {
                    let stored = u32::from_le_bytes(buf[16..20].try_into().unwrap());
                    let mut check = buf.clone();
                    check[16..20].fill(0);
                    if crc32(&check[..]) != stored {
                        return Err(io::Error::new(
                            ErrorKind::InvalidData,
                            format!("handle base page {page_id} crc mismatch"),
                        ));
                    }
                }
            }
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => {
                buf.fill(0);
            }
            Err(e) => return Err(e),
        }
        if self.cache.len() >= 512
            && let Some(k) = self.cache.keys().next().copied()
        {
            self.cache.remove(&k);
        }
        self.cache.insert(page_id, buf.clone());
        Ok(buf)
    }

    fn write_page(
        &mut self,
        page_id: u32,
        mut page: Box<[u8; HANDLE_PAGE_SIZE]>,
    ) -> io::Result<()> {
        page[0..4].copy_from_slice(&PAGE_MAGIC);
        page[4..8].copy_from_slice(&PAGE_VERSION.to_le_bytes());
        page[8..12].copy_from_slice(&page_id.to_le_bytes());
        page[12..16].fill(0);
        page[16..20].fill(0);
        let crc = crc32(&page[..]);
        page[16..20].copy_from_slice(&crc.to_le_bytes());
        self.base
            .write_all_at(&page[..], page_id as u64 * HANDLE_PAGE_SIZE as u64)?;
        self.cache.insert(page_id, page);
        Ok(())
    }

    fn base_entry(&mut self, id: u64) -> io::Result<HandleEntry> {
        let page_id = (id / HANDLE_SLOTS_PER_PAGE as u64) as u32;
        let slot = (id % HANDLE_SLOTS_PER_PAGE as u64) as usize;
        let page = self.read_page(page_id)?;
        let off = HANDLE_PAGE_HEADER + slot * HANDLE_ENTRY_SIZE;
        Ok(HandleEntry::from_bytes(&page[off..off + HANDLE_ENTRY_SIZE]))
    }

    /// Lookup effective entry; free/absent returns None. Tombstone returns Some.
    pub fn lookup(&mut self, id: u64) -> io::Result<Option<HandleEntry>> {
        if let Some(e) = self.overlay.get(&id) {
            return Ok(if e.flags() == HANDLE_FREE {
                None
            } else {
                Some(*e)
            });
        }
        let e = self.base_entry(id)?;
        Ok(if e.flags() == HANDLE_FREE {
            None
        } else {
            Some(e)
        })
    }

    pub fn alloc(&mut self) -> io::Result<u64> {
        while let Some(id) = self.free_list.pop() {
            if self.lookup(id)?.is_none() {
                return Ok(id);
            }
        }
        let id = self.next_id;
        self.next_id += 1;
        Ok(id)
    }

    fn append_log(&mut self, id: u64, entry: HandleEntry) -> io::Result<()> {
        let mut rec = [0u8; HANDLE_LOG_RECORD_SIZE];
        rec[0..8].copy_from_slice(&id.to_le_bytes());
        rec[8..24].copy_from_slice(&entry.to_bytes());
        rec[24..28].fill(0);
        let crc = crc32(&rec[0..28]);
        rec[28..32].copy_from_slice(&crc.to_le_bytes());
        self.log.write_all_at(&rec, self.log_end)?;
        self.log_end += HANDLE_LOG_RECORD_SIZE as u64;
        self.overlay.insert(id, entry);
        self.max_seq = self.max_seq.max(entry.seq);
        if self.log_end >= HANDLE_LOG_MERGE_THRESHOLD {
            self.merge()?;
        }
        Ok(())
    }

    pub fn put(&mut self, id: u64, loc: RecordLoc, seq: u64) -> io::Result<()> {
        self.append_log(id, HandleEntry::alive(loc, seq))
    }

    pub fn tombstone(&mut self, id: u64, loc: RecordLoc, seq: u64) -> io::Result<()> {
        self.append_log(id, HandleEntry::tombstone(loc, seq))
    }

    /// Mark handle free; returns true if it was alive/tombstone before.
    pub fn free(&mut self, id: u64) -> io::Result<bool> {
        let Some(cur) = self.lookup(id)? else {
            return Ok(false);
        };
        let seq = cur.seq;
        self.append_log(id, HandleEntry::free(seq))?;
        if !self.free_list.contains(&id) {
            self.free_list.push(id);
        }
        Ok(true)
    }

    /// CAS update location for GC relocation. Preserves seq.
    pub fn cas_update_loc(
        &mut self,
        id: u64,
        expected: RecordLoc,
        new_loc: RecordLoc,
    ) -> io::Result<bool> {
        let Some(cur) = self.lookup(id)? else {
            return Ok(false);
        };
        if (cur.flags() != HANDLE_ALIVE && cur.flags() != HANDLE_TOMBSTONE)
            || cur.segment_id() != expected.segment_id
            || cur.offset() != expected.offset
            || cur.len() != expected.len
        {
            return Ok(false);
        }
        let next = HandleEntry {
            loc: HandleEntry::pack(new_loc.segment_id, new_loc.offset, new_loc.len, cur.flags()),
            seq: cur.seq,
        };
        self.append_log(id, next)?;
        Ok(true)
    }

    /// Reserve a specific id for WAL replay (bump high-water, drop from free list).
    pub fn ensure_id(&mut self, id: u64) {
        if id >= self.next_id {
            self.next_id = id + 1;
        }
        self.free_list.retain(|&x| x != id);
    }

    pub fn next_seq(&self) -> u64 {
        self.max_seq.wrapping_add(1).max(1)
    }

    pub fn next_id(&self) -> u64 {
        self.next_id
    }

    pub fn log_bytes(&self) -> u64 {
        self.log_end
    }

    pub fn free_count(&self) -> usize {
        self.free_list.len()
    }

    pub fn collect_live(&mut self) -> io::Result<Vec<(u64, HandleEntry)>> {
        let mut out = Vec::new();
        let pages = self.next_id.div_ceil(HANDLE_SLOTS_PER_PAGE as u64) as u32;
        for page_id in 0..pages {
            let page = self.read_page(page_id)?;
            for slot in 0..HANDLE_SLOTS_PER_PAGE {
                let id = page_id as u64 * HANDLE_SLOTS_PER_PAGE as u64 + slot as u64;
                if id >= self.next_id {
                    break;
                }
                let e = if let Some(ov) = self.overlay.get(&id) {
                    *ov
                } else {
                    let off = HANDLE_PAGE_HEADER + slot * HANDLE_ENTRY_SIZE;
                    HandleEntry::from_bytes(&page[off..off + HANDLE_ENTRY_SIZE])
                };
                if e.flags() != HANDLE_FREE {
                    out.push((id, e));
                }
            }
        }
        Ok(out)
    }

    /// Flush delta log into base pages, persist meta, truncate log.
    pub fn merge(&mut self) -> io::Result<()> {
        if self.overlay.is_empty() && self.log_end == 0 {
            return Ok(());
        }
        let mut by_page: std::collections::BTreeMap<u32, Vec<(u64, HandleEntry)>> =
            std::collections::BTreeMap::new();
        for (&id, &entry) in &self.overlay {
            let page_id = (id / HANDLE_SLOTS_PER_PAGE as u64) as u32;
            by_page.entry(page_id).or_default().push((id, entry));
        }
        for (page_id, entries) in by_page {
            let mut page = self.read_page(page_id)?;
            for (id, entry) in entries {
                let slot = (id % HANDLE_SLOTS_PER_PAGE as u64) as usize;
                let off = HANDLE_PAGE_HEADER + slot * HANDLE_ENTRY_SIZE;
                page[off..off + HANDLE_ENTRY_SIZE].copy_from_slice(&entry.to_bytes());
            }
            self.write_page(page_id, page)?;
        }
        self.base.sync_data()?;

        let mut mb = [0u8; META_SIZE];
        mb[0..8].copy_from_slice(&self.next_id.to_le_bytes());
        let crc = crc32(&mb[0..8]);
        mb[8..12].copy_from_slice(&crc.to_le_bytes());
        mb[12..16].copy_from_slice(&META_MAGIC.to_le_bytes());
        self.meta.write_all_at(&mb, 0)?;
        self.meta.sync_data()?;

        self.log.set_len(0)?;
        self.log.sync_data()?;
        self.log_end = 0;
        self.overlay.clear();
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.merge()
    }

    /// True when all delta-log records have been merged into the base file.
    pub fn is_clean(&self) -> bool {
        self.overlay.is_empty() && self.log_end == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn loc(seg: u32, off: u32, len: u16) -> RecordLoc {
        RecordLoc {
            segment_id: seg,
            offset: off,
            len,
            flags: 0,
        }
    }

    #[test]
    fn entry_pack_roundtrip() {
        let l = loc(0xFFFFF, 0x8_3880, 0xFFF0);
        let e = HandleEntry::alive(l, u64::MAX - 7);
        let b = e.to_bytes();
        let d = HandleEntry::from_bytes(&b);
        assert_eq!(e, d);
        assert_eq!(d.segment_id(), 0xFFFFF);
        assert_eq!(d.offset(), 0x8_3880);
        assert_eq!(d.len(), 0xFFF0);
        assert!(d.is_alive());
        assert_eq!(d.seq, u64::MAX - 7);
    }

    #[test]
    fn alloc_put_lookup_free_reuse() {
        let tmp = tempfile::tempdir().unwrap();
        let mut ht = HandleTable::open(tmp.path()).unwrap();
        let id0 = ht.alloc().unwrap();
        assert_eq!(id0, 1, "data_id 0 is reserved");
        ht.put(id0, loc(1, 8192, 100), 1).unwrap();
        let e = ht.lookup(id0).unwrap().unwrap();
        assert!(e.is_alive());
        assert_eq!(e.offset(), 8192);
        assert_eq!(e.seq, 1);

        let id1 = ht.alloc().unwrap();
        assert_ne!(id0, id1);
        ht.put(id1, loc(1, 8300, 50), 2).unwrap();
        assert!(ht.free(id0).unwrap());
        assert!(ht.lookup(id0).unwrap().is_none());

        let reused = ht.alloc().unwrap();
        assert_eq!(reused, id0, "free-list should reuse freed data_id");
        ht.put(reused, loc(1, 8400, 20), 3).unwrap();
        assert_eq!(ht.lookup(reused).unwrap().unwrap().offset(), 8400);
    }

    #[test]
    fn alloc_after_reopen_skips_reserved_zero() {
        let tmp = tempfile::tempdir().unwrap();
        {
            let mut ht = HandleTable::open(tmp.path()).unwrap();
            let id = ht.alloc().unwrap();
            assert_eq!(id, 1);
            ht.put(id, loc(1, 8192, 64), 1).unwrap();
        }
        let mut ht = HandleTable::open(tmp.path()).unwrap();
        assert_eq!(ht.alloc().unwrap(), 2);
    }

    #[test]
    fn tombstone_and_reopen_replay_log() {
        let tmp = tempfile::tempdir().unwrap();
        let id;
        {
            let mut ht = HandleTable::open(tmp.path()).unwrap();
            id = ht.alloc().unwrap();
            ht.put(id, loc(1, 8192, 64), 1).unwrap();
            ht.tombstone(id, loc(1, 8300, 32), 2).unwrap();
        }
        let mut ht2 = HandleTable::open(tmp.path()).unwrap();
        let e = ht2.lookup(id).unwrap().unwrap();
        assert!(e.is_tombstone());
        assert_eq!(e.offset(), 8300);
        assert_eq!(ht2.next_seq(), 3);
        ht2.sync().unwrap();
        let mut ht3 = HandleTable::open(tmp.path()).unwrap();
        let e = ht3.lookup(id).unwrap().unwrap();
        assert!(e.is_tombstone());
        assert_eq!(e.offset(), 8300);
        assert_eq!(ht3.log_bytes(), 0);
    }

    #[test]
    fn torn_log_tail_truncated() {
        let tmp = tempfile::tempdir().unwrap();
        let id;
        {
            let mut ht = HandleTable::open(tmp.path()).unwrap();
            id = ht.alloc().unwrap();
            ht.put(id, loc(1, 8192, 64), 1).unwrap();
        }
        let log_path = tmp.path().join("handle.log");
        let mut f = OpenOptions::new().append(true).open(&log_path).unwrap();
        use std::io::Write;
        f.write_all(&[0xAA; 10]).unwrap();
        drop(f);
        let mut ht = HandleTable::open(tmp.path()).unwrap();
        assert!(ht.lookup(id).unwrap().is_some());
        assert_eq!(ht.log_bytes(), HANDLE_LOG_RECORD_SIZE as u64);
    }
}
