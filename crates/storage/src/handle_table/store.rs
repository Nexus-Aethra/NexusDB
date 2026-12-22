use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use crate::file_at::FileAt;
use crate::wal::crc32;

use super::format::*;

pub struct HandleTable {
    pub(super) dir: PathBuf,
    pub(super) base: File,
    pub(super) log: File,
    pub(super) meta: File,
    pub(super) log_end: u64,
    pub(super) next_id: u64,
    pub(super) max_seq: u64,
    pub(super) overlay: HashMap<u64, HandleEntry>,
    pub(super) free_list: Vec<u64>,
    pub(super) cache: HashMap<u32, Box<[u8; HANDLE_PAGE_SIZE]>>,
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

    pub(super) fn read_page(&mut self, page_id: u32) -> io::Result<Box<[u8; HANDLE_PAGE_SIZE]>> {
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

    pub(super) fn base_entry(&mut self, id: u64) -> io::Result<HandleEntry> {
        let page_id = (id / HANDLE_SLOTS_PER_PAGE as u64) as u32;
        let slot = (id % HANDLE_SLOTS_PER_PAGE as u64) as usize;
        let page = self.read_page(page_id)?;
        let off = HANDLE_PAGE_HEADER + slot * HANDLE_ENTRY_SIZE;
        Ok(HandleEntry::from_bytes(&page[off..off + HANDLE_ENTRY_SIZE]))
    }

    pub(super) fn append_log(&mut self, id: u64, entry: HandleEntry) -> io::Result<()> {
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
