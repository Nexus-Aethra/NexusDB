//! Offline reader/writer for the SegmentV2 data store (pure std + page crate).
//!
//! Mirrors the on-disk formats written by `crates/storage`:
//! - `segments/db_<hex>/segments/seg_XXXXXXXX.dat` (8 MiB append-only segments)
//! - `segments/db_<hex>/handles/handle.{base,log,meta}` (data_id -> RecordLoc)
//!
//! The scanner stays async/engine-free: everything here is synchronous byte IO.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const SEGMENT_DATA_START: u64 = 8192;
pub const SEGMENT_HEADER_SLOT: usize = 4096;
pub const RECORD_HEADER_SIZE: usize = 64;
pub const MAX_INLINE_PAYLOAD: usize = 60 * 1024;

pub const REC_KIND_VALUE: u16 = 1;
pub const REC_KIND_TOMBSTONE: u16 = 2;
pub const REC_KIND_EXTENT_MANIFEST: u16 = 3;
pub const REC_KIND_EXTENT_DATA: u16 = 4;
pub const REC_KIND_TXN_COMMIT: u16 = 5;
pub const REC_FLAG_PAYLOAD_CRC: u16 = 1;

pub const HANDLE_PAGE_SIZE: usize = 4096;
pub const HANDLE_PAGE_HEADER: usize = 32;
pub const HANDLE_ENTRY_SIZE: usize = 16;
pub const HANDLE_SLOTS_PER_PAGE: usize =
    (HANDLE_PAGE_SIZE - HANDLE_PAGE_HEADER) / HANDLE_ENTRY_SIZE;
pub const HANDLE_LOG_RECORD_SIZE: usize = 32;
pub const HANDLE_FREE: u16 = 0;
pub const HANDLE_ALIVE: u16 = 1;
pub const HANDLE_TOMBSTONE: u16 = 2;

const SEG_MAGIC: [u8; 8] = *b"NXSEG001";
const REC_MAGIC: [u8; 4] = *b"NXR1";
const PAGE_MAGIC: [u8; 4] = *b"NXHT";
const META_MAGIC: u32 = 0x4E58_484D;

/// CRC32 (IEEE), same polynomial as storage::wal::crc32.
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                0xEDB8_8320 ^ (crc >> 1)
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct RecordLoc {
    pub segment_id: u32,
    pub offset: u32,
    pub len: u16,
}

impl RecordLoc {
    pub fn from_bytes(b: &[u8]) -> Self {
        Self {
            segment_id: u32::from_le_bytes(b[0..4].try_into().unwrap()),
            offset: u32::from_le_bytes(b[4..8].try_into().unwrap()),
            len: u16::from_le_bytes(b[8..10].try_into().unwrap()),
        }
    }
    pub fn to_bytes(self) -> [u8; 12] {
        let mut b = [0u8; 12];
        b[0..4].copy_from_slice(&self.segment_id.to_le_bytes());
        b[4..8].copy_from_slice(&self.offset.to_le_bytes());
        b[8..10].copy_from_slice(&self.len.to_le_bytes());
        b
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct HandleEntry {
    pub segment_id: u32,
    pub offset: u32,
    pub len: u16,
    pub flags: u16,
    pub seq: u64,
}

impl HandleEntry {
    pub fn from_bytes(b: &[u8]) -> Self {
        let loc = u64::from_le_bytes(b[0..8].try_into().unwrap());
        let seq = u64::from_le_bytes(b[8..16].try_into().unwrap());
        Self {
            segment_id: ((loc >> 44) & 0xF_FFFF) as u32,
            offset: ((loc >> 20) & 0xFF_FFFF) as u32,
            len: ((loc >> 4) & 0xFFFF) as u16,
            flags: (loc & 0xF) as u16,
            seq,
        }
    }
    pub fn to_bytes(self) -> [u8; HANDLE_ENTRY_SIZE] {
        let loc = ((self.segment_id as u64 & 0xF_FFFF) << 44)
            | ((self.offset as u64 & 0xFF_FFFF) << 20)
            | ((self.len as u64 & 0xFFFF) << 4)
            | (self.flags as u64 & 0xF);
        let mut b = [0u8; HANDLE_ENTRY_SIZE];
        b[0..8].copy_from_slice(&loc.to_le_bytes());
        b[8..16].copy_from_slice(&self.seq.to_le_bytes());
        b
    }
    pub fn loc(&self) -> RecordLoc {
        RecordLoc {
            segment_id: self.segment_id,
            offset: self.offset,
            len: self.len,
        }
    }
    pub fn flags_name(&self) -> &'static str {
        match self.flags {
            HANDLE_FREE => "free",
            HANDLE_ALIVE => "alive",
            HANDLE_TOMBSTONE => "tombstone",
            _ => "unknown",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct SegmentHeader {
    pub writer_id: u32,
    pub allocation_epoch: u64,
    pub committed_bytes: u64,
    pub record_count: u64,
    pub max_lsn: u64,
    pub header_sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct RecordHeader {
    pub kind: u16,
    pub flags: u16,
    pub data_id: u64,
    pub txn_id: u64,
    pub seq: u64,
    pub epoch: u32,
    pub payload_len: u32,
}

pub fn record_kind_name(kind: u16) -> &'static str {
    match kind {
        REC_KIND_VALUE => "value",
        REC_KIND_TOMBSTONE => "tombstone",
        REC_KIND_EXTENT_MANIFEST => "extent_manifest",
        REC_KIND_EXTENT_DATA => "extent_data",
        REC_KIND_TXN_COMMIT => "txn_commit",
        _ => "unknown",
    }
}

#[derive(Clone, Debug)]
pub struct ScannedRecord {
    pub loc: RecordLoc,
    pub header: RecordHeader,
    pub payload: Vec<u8>,
    pub payload_crc_ok: bool,
}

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

/// One discovered segment store directory (`segments/db_<hex>`).
#[derive(Debug, Clone)]
pub struct StoreDir {
    pub db_label: String,
    pub db_name: String,
    pub dir: PathBuf,
    pub handles_dir: PathBuf,
    pub segments_dir: PathBuf,
}

impl StoreDir {
    pub fn handles_dir(&self) -> &Path {
        &self.handles_dir
    }
    pub fn segments_dir(&self) -> &Path {
        &self.segments_dir
    }
}

fn decode_db_label(label: &str) -> String {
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

/// Discover all segment stores under `<shard_path>/segments/db_*`.
pub fn discover_stores(shard_path: &Path) -> Vec<StoreDir> {
    let root = shard_path.join("segments");
    let Ok(rd) = fs::read_dir(&root) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for ent in rd.flatten() {
        let path = ent.path();
        if !path.is_dir() {
            continue;
        }
        let label = ent.file_name().to_string_lossy().to_string();
        if !label.starts_with("db_") {
            continue;
        }
        let db_name = decode_db_label(&label);
        out.push(StoreDir {
            handles_dir: path.join("handles"),
            segments_dir: path.join("segments"),
            db_label: label,
            db_name,
            dir: path,
        });
    }
    out.sort_by(|a, b| a.db_label.cmp(&b.db_label));
    out
}

pub fn list_segment_ids(dir: &Path) -> Vec<u32> {
    let mut out = Vec::new();
    let Ok(rd) = fs::read_dir(dir) else {
        return out;
    };
    for ent in rd.flatten() {
        let name = ent.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(rest) = name
            .strip_prefix("seg_")
            .and_then(|s| s.strip_suffix(".dat"))
        {
            if let Ok(id) = rest.parse::<u32>() {
                out.push(id);
            }
        }
    }
    out.sort_unstable();
    out
}

pub fn segment_path(dir: &Path, id: u32) -> PathBuf {
    dir.join(format!("seg_{id:08}.dat"))
}

/// Read both A/B header slots of a segment file; pick the newest valid one.
pub fn read_segment_header(path: &Path) -> io::Result<Option<SegmentHeader>> {
    let mut f = File::open(path)?;
    let mut best: Option<SegmentHeader> = None;
    for slot_idx in 0..2u64 {
        let mut buf = [0u8; 60];
        f.seek(SeekFrom::Start(slot_idx * SEGMENT_HEADER_SLOT as u64))?;
        match f.read_exact(&mut buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => continue,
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

/// Read a record at `loc` from a segment file, validating its header/payload.
pub fn read_record_at(path: &Path, loc: RecordLoc) -> Result<ScannedRecord, String> {
    let mut f = File::open(path).map_err(|e| format!("open {}: {e}", path.display()))?;
    let mut buf = vec![0u8; loc.len as usize];
    f.seek(SeekFrom::Start(loc.offset as u64))
        .map_err(|e| e.to_string())?;
    f.read_exact(&mut buf).map_err(|e| e.to_string())?;
    let (header, payload, payload_crc_ok) = decode_record(&buf)?;
    Ok(ScannedRecord {
        loc,
        header,
        payload: payload.to_vec(),
        payload_crc_ok,
    })
}

/// Scan all committed records in a segment file sequentially.
pub fn scan_segment(path: &Path) -> Result<Vec<ScannedRecord>, String> {
    let hdr = read_segment_header(path)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| "no valid segment header slot".to_string())?;
    let committed = hdr.committed_bytes;
    if committed < SEGMENT_DATA_START {
        return Ok(Vec::new());
    }
    let mut f = File::open(path).map_err(|e| e.to_string())?;
    f.seek(SeekFrom::Start(SEGMENT_DATA_START))
        .map_err(|e| e.to_string())?;
    let mut data = vec![0u8; (committed - SEGMENT_DATA_START) as usize];
    f.read_exact(&mut data).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    let mut off = 0usize;
    while off + RECORD_HEADER_SIZE <= data.len() {
        let total = u32::from_le_bytes(data[off + 12..off + 16].try_into().unwrap()) as usize;
        if total < RECORD_HEADER_SIZE || off + total > data.len() {
            break;
        }
        match decode_record(&data[off..off + total]) {
            Ok((header, payload, payload_crc_ok)) => {
                out.push(ScannedRecord {
                    loc: RecordLoc {
                        segment_id: 0,
                        offset: (SEGMENT_DATA_START as usize + off) as u32,
                        len: total as u16,
                    },
                    header,
                    payload: payload.to_vec(),
                    payload_crc_ok,
                });
                off += total;
            }
            Err(_) => break,
        }
    }
    Ok(out)
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handle_entry_roundtrip() {
        let e = HandleEntry {
            segment_id: 0x12345,
            offset: 8192,
            len: 128,
            flags: HANDLE_ALIVE,
            seq: 0x0102_0304_0506_0708,
        };
        let d = HandleEntry::from_bytes(&e.to_bytes());
        assert_eq!(e, d);
    }

    #[test]
    fn record_and_writer_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let store = StoreDir {
            db_label: "db_6462".into(),
            db_name: "db".into(),
            dir: tmp.path().to_path_buf(),
            handles_dir: tmp.path().join("handles"),
            segments_dir: tmp.path().join("segments"),
        };
        let mut w = SegmentStoreWriter::create(&store).unwrap();
        let loc = w.write_value(1, 1, b"hello world").unwrap();
        let big = vec![0xABu8; MAX_INLINE_PAYLOAD * 2 + 7];
        let loc_big = w.write_value(2, 2, &big).unwrap();
        w.finish().unwrap();
        let rec = read_record_at(&segment_path(&store.segments_dir, loc.segment_id), loc).unwrap();
        assert_eq!(rec.payload, b"hello world");
        assert_eq!(rec.header.data_id, 1);
        let mut entries = BTreeMap::new();
        entries.insert(
            1,
            HandleEntry {
                segment_id: loc.segment_id,
                offset: loc.offset,
                len: loc.len,
                flags: HANDLE_ALIVE,
                seq: 1,
            },
        );
        entries.insert(
            2,
            HandleEntry {
                segment_id: loc_big.segment_id,
                offset: loc_big.offset,
                len: loc_big.len,
                flags: HANDLE_ALIVE,
                seq: 2,
            },
        );
        write_handles(&store.handles_dir, &entries, 3).unwrap();
        let snap = load_handles(&store.handles_dir).unwrap();
        assert_eq!(snap.entries.len(), 2);
        assert_eq!(snap.bad_pages, 0);
        let v1 = read_handle_value(&store, &snap.entries[&1])
            .unwrap()
            .unwrap();
        assert_eq!(v1, b"hello world");
        let v2 = read_handle_value(&store, &snap.entries[&2])
            .unwrap()
            .unwrap();
        assert_eq!(v2, big);
    }
}
