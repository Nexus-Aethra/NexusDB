// SegmentV2 handle 读写与扫描（从 segment.rs 拆出）。
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use super::types::{HandleEntry, RecordLoc, StoreDir};
use super::*;

/// Effective handle table entries + integrity stats, replayed from base + log.
#[derive(Debug, Default)]
pub struct HandleSnapshot {
    pub entries: BTreeMap<u64, HandleEntry>,
    pub next_id: u64,
    pub pages_read: u32,
    pub bad_pages: u32,
    pub log_records: u32,
    pub bad_log_records: u32,
}

pub fn load_handles(handles_dir: &Path) -> io::Result<HandleSnapshot> {
    let mut snap = HandleSnapshot {
        next_id: 1,
        ..Default::default()
    };
    // Base pages.
    let base_path = handles_dir.join("handle.base");
    if let Ok(data) = fs::read(&base_path) {
        let pages = data.len().div_ceil(HANDLE_PAGE_SIZE);
        for page_id in 0..pages {
            let start = page_id * HANDLE_PAGE_SIZE;
            if start + HANDLE_PAGE_SIZE > data.len() {
                break;
            }
            let page = &data[start..start + HANDLE_PAGE_SIZE];
            if page[0..4] == [0u8; 4] {
                continue; // sparse/unused page
            }
            let magic_ok = page[0..4] == PAGE_MAGIC;
            let stored_crc = u32::from_le_bytes(page[16..20].try_into().unwrap());
            let mut check = page.to_vec();
            check[16..20].fill(0);
            let crc_ok = crc32(&check) == stored_crc;
            snap.pages_read += 1;
            if !magic_ok || !crc_ok {
                snap.bad_pages += 1;
                continue;
            }
            for slot in 0..HANDLE_SLOTS_PER_PAGE {
                let id = page_id as u64 * HANDLE_SLOTS_PER_PAGE as u64 + slot as u64;
                let off = HANDLE_PAGE_HEADER + slot * HANDLE_ENTRY_SIZE;
                let e = HandleEntry::from_bytes(&page[off..off + HANDLE_ENTRY_SIZE]);
                if e.flags != HANDLE_FREE {
                    snap.entries.insert(id, e);
                }
            }
        }
    }
    // Delta log overlay (last write wins).
    let log_path = handles_dir.join("handle.log");
    if let Ok(data) = fs::read(&log_path) {
        let mut off = 0usize;
        while off + HANDLE_LOG_RECORD_SIZE <= data.len() {
            let rec = &data[off..off + HANDLE_LOG_RECORD_SIZE];
            let crc = u32::from_le_bytes(rec[28..32].try_into().unwrap());
            if crc32(&rec[0..28]) != crc {
                snap.bad_log_records += 1;
                break;
            }
            let id = u64::from_le_bytes(rec[0..8].try_into().unwrap());
            let e = HandleEntry::from_bytes(&rec[8..24]);
            snap.log_records += 1;
            if e.flags == HANDLE_FREE {
                snap.entries.remove(&id);
            } else {
                snap.entries.insert(id, e);
            }
            off += HANDLE_LOG_RECORD_SIZE;
        }
    }
    // Meta high-water.
    let meta_path = handles_dir.join("handle.meta");
    if let Ok(data) = fs::read(&meta_path) {
        if data.len() >= 16 {
            let next_id = u64::from_le_bytes(data[0..8].try_into().unwrap());
            let stored_crc = u32::from_le_bytes(data[8..12].try_into().unwrap());
            let magic = u32::from_le_bytes(data[12..16].try_into().unwrap());
            if magic == META_MAGIC && crc32(&data[0..8]) == stored_crc {
                snap.next_id = next_id;
            }
        }
    }
    if let Some((max_id, _)) = snap.entries.iter().next_back() {
        snap.next_id = snap.next_id.max(max_id + 1);
    }
    Ok(snap)
}

fn parse_manifest(payload: &[u8]) -> Result<(u32, Vec<RecordLoc>), String> {
    if payload.len() < 8 {
        return Err("short extent manifest".into());
    }
    let total = u32::from_le_bytes(payload[0..4].try_into().unwrap());
    let count = u32::from_le_bytes(payload[4..8].try_into().unwrap()) as usize;
    if payload.len() < 8 + count * 12 {
        return Err("extent manifest truncated".into());
    }
    let mut locs = Vec::with_capacity(count);
    for i in 0..count {
        let off = 8 + i * 12;
        locs.push(RecordLoc::from_bytes(&payload[off..off + 12]));
    }
    Ok((total, locs))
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

/// Resolve an alive handle's value; returns None for tombstone/commit records.
pub fn read_handle_value(store: &StoreDir, entry: &HandleEntry) -> Result<Option<Vec<u8>>, String> {
    let path = segment_path(&store.segments_dir, entry.segment_id);
    let rec = read_record_at(&path, entry.loc())?;
    match rec.header.kind {
        REC_KIND_VALUE => Ok(Some(rec.payload)),
        REC_KIND_TOMBSTONE | REC_KIND_TXN_COMMIT => Ok(None),
        REC_KIND_EXTENT_MANIFEST => {
            let (total, locs) = parse_manifest(&rec.payload)?;
            let mut out = Vec::with_capacity(total as usize);
            for l in locs {
                let p = segment_path(&store.segments_dir, l.segment_id);
                let er = read_record_at(&p, l)?;
                if er.header.kind != REC_KIND_EXTENT_DATA {
                    return Err("manifest points to non-extent record".into());
                }
                out.extend_from_slice(&er.payload);
            }
            if out.len() != total as usize {
                return Err(format!(
                    "extent total mismatch: got {} expected {total}",
                    out.len()
                ));
            }
            Ok(Some(out))
        }
        other => Err(format!("unexpected record kind {other}")),
    }
}

// ======================= migration writers =======================

pub struct SegmentStoreWriter {
    pub segments_dir: PathBuf,
    active_id: u32,
    file: File,
    pending_end: u64,
    record_count: u64,
    max_lsn: u64,
    next_segment_id: u32,
}

impl SegmentStoreWriter {
    pub fn create(store: &StoreDir) -> io::Result<Self> {
        fs::create_dir_all(&store.segments_dir)?;
        let dir = store.segments_dir.clone();
        let mut w = Self {
            segments_dir: dir,
            active_id: 1,
            file: Self::open_new_segment(&store.segments_dir, 1)?,
            pending_end: SEGMENT_DATA_START,
            record_count: 0,
            max_lsn: 0,
            next_segment_id: 2,
        };
        // placeholder file opened; header written on finish/rotate
        w.file.flush()?;
        Ok(w)
    }

    fn open_new_segment(dir: &Path, id: u32) -> io::Result<File> {
        let path = segment_path(dir, id);
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(path)?;
        f.set_len(SEGMENT_DATA_START)?;
        f.seek(SeekFrom::Start(SEGMENT_DATA_START))?;
        Ok(f)
    }

    fn write_segment_header(&mut self) -> io::Result<()> {
        let hdr = SegmentHeader {
            writer_id: 0,
            allocation_epoch: self.active_id as u64,
            committed_bytes: self.pending_end,
            record_count: self.record_count,
            max_lsn: self.max_lsn,
            header_sequence: 2,
        };
        let slot = encode_segment_slot(&hdr);
        self.file.seek(SeekFrom::Start(0))?;
        self.file.write_all(&slot)?;
        self.file.flush()?;
        Ok(())
    }

    fn rotate(&mut self) -> io::Result<()> {
        self.write_segment_header()?;
        self.active_id = self.next_segment_id;
        self.next_segment_id += 1;
        self.file = Self::open_new_segment(&self.segments_dir, self.active_id)?;
        self.pending_end = SEGMENT_DATA_START;
        self.record_count = 0;
        self.max_lsn = 0;
        Ok(())
    }

    fn append_record(
        &mut self,
        kind: u16,
        data_id: u64,
        seq: u64,
        payload: &[u8],
    ) -> io::Result<RecordLoc> {
        let rec = build_record(kind, data_id, 0, seq, self.active_id, payload)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        if self.pending_end as usize + rec.len() > 8 * 1024 * 1024 {
            self.rotate()?;
        }
        let offset = self.pending_end as u32;
        self.file.seek(SeekFrom::Start(self.pending_end))?;
        self.file.write_all(&rec)?;
        self.pending_end += rec.len() as u64;
        self.record_count += 1;
        self.max_lsn = self.max_lsn.max(seq);
        Ok(RecordLoc {
            segment_id: self.active_id,
            offset,
            len: rec.len() as u16,
        })
    }

    /// Write a value record (inline or extent manifest for >60 KiB).
    pub fn write_value(&mut self, data_id: u64, seq: u64, value: &[u8]) -> io::Result<RecordLoc> {
        if value.len() <= MAX_INLINE_PAYLOAD {
            return self.append_record(REC_KIND_VALUE, data_id, seq, value);
        }
        let mut locs = Vec::new();
        for chunk in value.chunks(MAX_INLINE_PAYLOAD) {
            locs.push(self.append_record(REC_KIND_EXTENT_DATA, data_id, seq, chunk)?);
        }
        let manifest = encode_manifest(value.len() as u32, &locs);
        self.append_record(REC_KIND_EXTENT_MANIFEST, data_id, seq, &manifest)
    }

    pub fn finish(mut self) -> io::Result<()> {
        self.write_segment_header()?;
        self.file.sync_data()?;
        Ok(())
    }
}

pub fn write_handles(
    handles_dir: &Path,
    entries: &BTreeMap<u64, HandleEntry>,
    next_id: u64,
) -> io::Result<()> {
    fs::create_dir_all(handles_dir)?;
    let max_id = entries.keys().next_back().copied().unwrap_or(0);
    let pages = if max_id == 0 {
        1
    } else {
        ((max_id / HANDLE_SLOTS_PER_PAGE as u64) + 1) as usize
    };
    let mut base = vec![0u8; pages * HANDLE_PAGE_SIZE];
    for (&id, entry) in entries {
        let page_id = (id / HANDLE_SLOTS_PER_PAGE as u64) as usize;
        let slot = (id % HANDLE_SLOTS_PER_PAGE as u64) as usize;
        let page = &mut base[page_id * HANDLE_PAGE_SIZE..(page_id + 1) * HANDLE_PAGE_SIZE];
        let off = HANDLE_PAGE_HEADER + slot * HANDLE_ENTRY_SIZE;
        page[off..off + HANDLE_ENTRY_SIZE].copy_from_slice(&entry.to_bytes());
    }
    for page_id in 0..pages {
        let page = &mut base[page_id * HANDLE_PAGE_SIZE..(page_id + 1) * HANDLE_PAGE_SIZE];
        page[0..4].copy_from_slice(&PAGE_MAGIC);
        page[4..8].copy_from_slice(&1u32.to_le_bytes());
        page[8..12].copy_from_slice(&(page_id as u32).to_le_bytes());
        page[12..16].fill(0);
        page[16..20].fill(0);
        let crc = crc32(page);
        page[16..20].copy_from_slice(&crc.to_le_bytes());
    }
    fs::write(handles_dir.join("handle.base"), &base)?;
    fs::write(handles_dir.join("handle.log"), b"")?;
    let mut meta = [0u8; 16];
    meta[0..8].copy_from_slice(&next_id.to_le_bytes());
    let crc = crc32(&meta[0..8]);
    meta[8..12].copy_from_slice(&crc.to_le_bytes());
    meta[12..16].copy_from_slice(&META_MAGIC.to_le_bytes());
    fs::write(handles_dir.join("handle.meta"), meta)?;
    Ok(())
}
