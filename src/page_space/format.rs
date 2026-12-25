//! Binary WAL frames and checkpoint snapshots for the P1 page store.
//!
//! WAL file layout: 8-byte magic followed by frames `[len u32][crc32c u32][payload]`.
//! A frame is applied atomically on replay; a partial/corrupt tail is ignored
//! and truncated by the opener. Snapshots are CRC32C-protected and replaced
//! atomically via temp-file + fsync + rename + parent-dir fsync.

use super::{PageClass, PageError};

pub(crate) const SNAPSHOT_MAGIC: [u8; 4] = *b"NXP1";
pub(crate) const SNAPSHOT_VERSION: u32 = 1;
pub(crate) const WAL_MAGIC: [u8; 8] = *b"NXPWAL01";

const EVENT_CREATE_NAMESPACE: u8 = 1;
const EVENT_CREATE_SPACE: u8 = 2;
const EVENT_DROP_SPACE: u8 = 3;
const EVENT_DROP_NAMESPACE: u8 = 4;
const EVENT_SET_QUOTA: u8 = 5;
const EVENT_META_PUT: u8 = 6;
const EVENT_META_DELETE: u8 = 7;
const EVENT_PAGE_ALLOC: u8 = 8;
const EVENT_PAGE_FREE: u8 = 9;
const EVENT_PAGE_WRITE: u8 = 10;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum WalEvent {
    CreateNamespace {
        name: String,
        max_pages: Option<u64>,
        max_bytes: Option<u64>,
    },
    CreateSpace {
        name: String,
        class: PageClass,
        capacity: u32,
    },
    DropSpace {
        name: String,
    },
    DropNamespace,
    SetNamespaceQuota {
        max_pages: Option<u64>,
        max_bytes: Option<u64>,
    },
    MetaPut {
        key: Vec<u8>,
        value: Vec<u8>,
    },
    MetaDelete {
        key: Vec<u8>,
    },
    PageAlloc {
        space: String,
        index: u32,
        generation: u64,
        init: Option<Vec<u8>>,
    },
    PageFree {
        space: String,
        index: u32,
    },
    PageWrite {
        space: String,
        index: u32,
        generation: u64,
        data: Vec<u8>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WalFrame {
    pub lsn: u64,
    pub namespace: String,
    pub generation: u64,
    pub events: Vec<WalEvent>,
}

#[derive(Clone, Debug)]
pub(crate) struct SnapshotSpace {
    pub name: String,
    pub class: PageClass,
    pub capacity: u32,
    pub generation_seqs: Vec<u64>,
    pub allocated: Vec<(u32, u64, Vec<u8>)>,
}

#[derive(Clone, Debug)]
pub(crate) struct SnapshotNamespace {
    pub name: String,
    pub generation: u64,
    pub max_pages: Option<u64>,
    pub max_bytes: Option<u64>,
    pub meta: Vec<(Vec<u8>, Vec<u8>)>,
    pub spaces: Vec<SnapshotSpace>,
}

#[derive(Clone, Debug)]
pub(crate) struct Snapshot {
    pub last_lsn: u64,
    pub namespaces: Vec<SnapshotNamespace>,
}

// ---------------------------------------------------------------------------
// Primitive codec
// ---------------------------------------------------------------------------

fn put_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, v: &[u8]) {
    put_u32(out, v.len() as u32);
    out.extend_from_slice(v);
}

fn put_str(out: &mut Vec<u8>, v: &str) {
    put_bytes(out, v.as_bytes());
}

fn put_opt_u64(out: &mut Vec<u8>, v: Option<u64>) {
    put_u64(out, v.unwrap_or(u64::MAX));
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    fn read_exact(&mut self, n: usize) -> Result<&'a [u8], PageError> {
        if n > self.remaining() {
            return Err(PageError::Corrupt(format!(
                "unexpected end of persisted data at {} (need {n}, have {})",
                self.pos,
                self.remaining()
            )));
        }
        let out = &self.bytes[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, PageError> {
        Ok(self.read_exact(1)?[0])
    }

    fn u32(&mut self) -> Result<u32, PageError> {
        let b = self.read_exact(4)?;
        Ok(u32::from_le_bytes(b.try_into().expect("4 bytes")))
    }

    fn u64(&mut self) -> Result<u64, PageError> {
        let b = self.read_exact(8)?;
        Ok(u64::from_le_bytes(b.try_into().expect("8 bytes")))
    }

    fn opt_u64(&mut self) -> Result<Option<u64>, PageError> {
        let v = self.u64()?;
        Ok(if v == u64::MAX { None } else { Some(v) })
    }

    fn bytes(&mut self) -> Result<Vec<u8>, PageError> {
        let len = self.u32()? as usize;
        let limit = self.remaining();
        if len > limit {
            return Err(PageError::Corrupt(format!(
                "byte length {len} exceeds remaining {limit}"
            )));
        }
        Ok(self.read_exact(len)?.to_vec())
    }

    fn string(&mut self) -> Result<String, PageError> {
        let raw = self.bytes()?;
        String::from_utf8(raw)
            .map_err(|_| PageError::Corrupt("invalid UTF-8 string in persisted state".into()))
    }

    fn finish(&self) -> Result<(), PageError> {
        if self.remaining() != 0 {
            return Err(PageError::Corrupt(format!(
                "{} trailing bytes in persisted record",
                self.remaining()
            )));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Frame encoding / decoding
// ---------------------------------------------------------------------------

fn encode_event(out: &mut Vec<u8>, event: &WalEvent) {
    match event {
        WalEvent::CreateNamespace {
            name,
            max_pages,
            max_bytes,
        } => {
            put_u8(out, EVENT_CREATE_NAMESPACE);
            put_str(out, name);
            put_opt_u64(out, *max_pages);
            put_opt_u64(out, *max_bytes);
        }
        WalEvent::CreateSpace {
            name,
            class,
            capacity,
        } => {
            put_u8(out, EVENT_CREATE_SPACE);
            put_str(out, name);
            put_u8(out, class.code());
            put_u32(out, *capacity);
        }
        WalEvent::DropSpace { name } => {
            put_u8(out, EVENT_DROP_SPACE);
            put_str(out, name);
        }
        WalEvent::DropNamespace => {
            put_u8(out, EVENT_DROP_NAMESPACE);
        }
        WalEvent::SetNamespaceQuota {
            max_pages,
            max_bytes,
        } => {
            put_u8(out, EVENT_SET_QUOTA);
            put_opt_u64(out, *max_pages);
            put_opt_u64(out, *max_bytes);
        }
        WalEvent::MetaPut { key, value } => {
            put_u8(out, EVENT_META_PUT);
            put_bytes(out, key);
            put_bytes(out, value);
        }
        WalEvent::MetaDelete { key } => {
            put_u8(out, EVENT_META_DELETE);
            put_bytes(out, key);
        }
        WalEvent::PageAlloc {
            space,
            index,
            generation,
            init,
        } => {
            put_u8(out, EVENT_PAGE_ALLOC);
            put_str(out, space);
            put_u32(out, *index);
            put_u64(out, *generation);
            match init {
                Some(data) => {
                    put_u8(out, 1);
                    put_bytes(out, data);
                }
                None => put_u8(out, 0),
            }
        }
        WalEvent::PageFree { space, index } => {
            put_u8(out, EVENT_PAGE_FREE);
            put_str(out, space);
            put_u32(out, *index);
        }
        WalEvent::PageWrite {
            space,
            index,
            generation,
            data,
        } => {
            put_u8(out, EVENT_PAGE_WRITE);
            put_str(out, space);
            put_u32(out, *index);
            put_u64(out, *generation);
            put_bytes(out, data);
        }
    }
}

fn decode_event(r: &mut Reader<'_>) -> Result<WalEvent, PageError> {
    let tag = r.u8()?;
    match tag {
        EVENT_CREATE_NAMESPACE => {
            let name = r.string()?;
            let max_pages = r.opt_u64()?;
            let max_bytes = r.opt_u64()?;
            Ok(WalEvent::CreateNamespace {
                name,
                max_pages,
                max_bytes,
            })
        }
        EVENT_CREATE_SPACE => {
            let name = r.string()?;
            let class_code = r.u8()?;
            let class = PageClass::from_code(class_code).ok_or_else(|| {
                PageError::Corrupt(format!("unknown page class code {class_code}"))
            })?;
            let capacity = r.u32()?;
            Ok(WalEvent::CreateSpace {
                name,
                class,
                capacity,
            })
        }
        EVENT_DROP_SPACE => Ok(WalEvent::DropSpace { name: r.string()? }),
        EVENT_DROP_NAMESPACE => Ok(WalEvent::DropNamespace),
        EVENT_SET_QUOTA => {
            let max_pages = r.opt_u64()?;
            let max_bytes = r.opt_u64()?;
            Ok(WalEvent::SetNamespaceQuota {
                max_pages,
                max_bytes,
            })
        }
        EVENT_META_PUT => {
            let key = r.bytes()?;
            let value = r.bytes()?;
            Ok(WalEvent::MetaPut { key, value })
        }
        EVENT_META_DELETE => Ok(WalEvent::MetaDelete { key: r.bytes()? }),
        EVENT_PAGE_ALLOC => {
            let space = r.string()?;
            let index = r.u32()?;
            let generation = r.u64()?;
            let has_init = r.u8()?;
            let init = match has_init {
                0 => None,
                1 => Some(r.bytes()?),
                other => {
                    return Err(PageError::Corrupt(format!(
                        "invalid PageAlloc init flag {other}"
                    )));
                }
            };
            Ok(WalEvent::PageAlloc {
                space,
                index,
                generation,
                init,
            })
        }
        EVENT_PAGE_FREE => Ok(WalEvent::PageFree {
            space: r.string()?,
            index: r.u32()?,
        }),
        EVENT_PAGE_WRITE => {
            let space = r.string()?;
            let index = r.u32()?;
            let generation = r.u64()?;
            let data = r.bytes()?;
            Ok(WalEvent::PageWrite {
                space,
                index,
                generation,
                data,
            })
        }
        other => Err(PageError::Corrupt(format!(
            "unknown WAL event tag {other}"
        ))),
    }
}

pub(crate) fn encode_frame(frame: &WalFrame) -> Vec<u8> {
    let mut payload = Vec::new();
    put_u64(&mut payload, frame.lsn);
    put_str(&mut payload, &frame.namespace);
    put_u64(&mut payload, frame.generation);
    put_u32(&mut payload, frame.events.len() as u32);
    for event in &frame.events {
        encode_event(&mut payload, event);
    }
    let crc = ple::crc::crc32c(&payload);
    let mut out = Vec::with_capacity(8 + payload.len());
    put_u32(&mut out, payload.len() as u32);
    put_u32(&mut out, crc);
    out.extend_from_slice(&payload);
    out
}

fn decode_frame(payload: &[u8]) -> Result<WalFrame, PageError> {
    let mut r = Reader::new(payload);
    let lsn = r.u64()?;
    let namespace = r.string()?;
    let generation = r.u64()?;
    let count = r.u32()? as usize;
    if count > 1_000_000 {
        return Err(PageError::Corrupt(format!(
            "unreasonable WAL event count {count}"
        )));
    }
    let mut events = Vec::with_capacity(count);
    for _ in 0..count {
        events.push(decode_event(&mut r)?);
    }
    r.finish()?;
    Ok(WalFrame {
        lsn,
        namespace,
        generation,
        events,
    })
}

/// Parse all complete CRC-valid frames. Returns the frames and the byte length
/// of the valid prefix (including the 8-byte header). A partial or corrupt tail
/// is not an error; the caller truncates to `valid_len`.
pub(crate) fn scan_wal(bytes: &[u8]) -> Result<(Vec<WalFrame>, usize), PageError> {
    if bytes.is_empty() {
        return Ok((Vec::new(), 0));
    }
    if bytes.len() < WAL_MAGIC.len() {
        return Ok((Vec::new(), 0));
    }
    if bytes[..WAL_MAGIC.len()] != WAL_MAGIC {
        return Err(PageError::Corrupt("bad WAL magic".into()));
    }
    let mut frames = Vec::new();
    let mut pos = WAL_MAGIC.len();
    while pos < bytes.len() {
        if bytes.len() - pos < 8 {
            break;
        }
        let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("4B")) as usize;
        let crc = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().expect("4B"));
        let header_end = pos + 8;
        if len > bytes.len() - header_end {
            break;
        }
        let payload = &bytes[header_end..header_end + len];
        if ple::crc::crc32c(payload) != crc {
            break;
        }
        frames.push(decode_frame(payload)?);
        pos = header_end + len;
    }
    Ok((frames, pos))
}

// ---------------------------------------------------------------------------
// Snapshot encoding / decoding
// ---------------------------------------------------------------------------

pub(crate) fn encode_snapshot(snapshot: &Snapshot) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&SNAPSHOT_MAGIC);
    put_u32(&mut out, SNAPSHOT_VERSION);
    put_u64(&mut out, snapshot.last_lsn);
    put_u32(&mut out, snapshot.namespaces.len() as u32);
    for ns in &snapshot.namespaces {
        put_str(&mut out, &ns.name);
        put_u64(&mut out, ns.generation);
        put_opt_u64(&mut out, ns.max_pages);
        put_opt_u64(&mut out, ns.max_bytes);
        put_u32(&mut out, ns.meta.len() as u32);
        for (k, v) in &ns.meta {
            put_bytes(&mut out, k);
            put_bytes(&mut out, v);
        }
        put_u32(&mut out, ns.spaces.len() as u32);
        for space in &ns.spaces {
            put_str(&mut out, &space.name);
            put_u8(&mut out, space.class.code());
            put_u32(&mut out, space.capacity);
            put_u32(&mut out, space.generation_seqs.len() as u32);
            for seq in &space.generation_seqs {
                put_u64(&mut out, *seq);
            }
            put_u32(&mut out, space.allocated.len() as u32);
            for (index, generation, data) in &space.allocated {
                put_u32(&mut out, *index);
                put_u64(&mut out, *generation);
                out.extend_from_slice(data);
            }
        }
    }
    let crc = ple::crc::crc32c(&out);
    put_u32(&mut out, crc);
    out
}

pub(crate) fn decode_snapshot(bytes: &[u8]) -> Result<Snapshot, PageError> {
    if bytes.len() < 4 + 4 + 8 + 4 + 4 {
        return Err(PageError::Corrupt("snapshot too small".into()));
    }
    let payload = &bytes[..bytes.len() - 4];
    let stored_crc = u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().expect("4B"));
    if ple::crc::crc32c(payload) != stored_crc {
        return Err(PageError::Corrupt("snapshot CRC mismatch".into()));
    }
    let mut r = Reader::new(payload);
    let magic = r.read_exact(4)?;
    if magic != SNAPSHOT_MAGIC {
        return Err(PageError::Corrupt("bad snapshot magic".into()));
    }
    let version = r.u32()?;
    if version != SNAPSHOT_VERSION {
        return Err(PageError::UnsupportedFormat(version));
    }
    let last_lsn = r.u64()?;
    let ns_count = r.u32()? as usize;
    if ns_count > 1_000_000 {
        return Err(PageError::Corrupt("unreasonable namespace count".into()));
    }
    let mut namespaces = Vec::with_capacity(ns_count);
    for _ in 0..ns_count {
        let name = r.string()?;
        let generation = r.u64()?;
        let max_pages = r.opt_u64()?;
        let max_bytes = r.opt_u64()?;
        let meta_count = r.u32()? as usize;
        if meta_count > 10_000_000 {
            return Err(PageError::Corrupt("unreasonable metadata count".into()));
        }
        let mut meta = Vec::with_capacity(meta_count);
        for _ in 0..meta_count {
            meta.push((r.bytes()?, r.bytes()?));
        }
        let space_count = r.u32()? as usize;
        if space_count > 1_000_000 {
            return Err(PageError::Corrupt("unreasonable space count".into()));
        }
        let mut spaces = Vec::with_capacity(space_count);
        for _ in 0..space_count {
            let space_name = r.string()?;
            let class_code = r.u8()?;
            let class = PageClass::from_code(class_code).ok_or_else(|| {
                PageError::Corrupt(format!("unknown page class code {class_code}"))
            })?;
            let capacity = r.u32()?;
            let seq_count = r.u32()? as usize;
            if seq_count != capacity as usize {
                return Err(PageError::Corrupt(format!(
                    "generation table length {seq_count} != capacity {capacity}"
                )));
            }
            let mut generation_seqs = Vec::with_capacity(seq_count);
            for _ in 0..seq_count {
                generation_seqs.push(r.u64()?);
            }
            let alloc_count = r.u32()? as usize;
            if alloc_count > capacity as usize {
                return Err(PageError::Corrupt(format!(
                    "allocated count {alloc_count} exceeds capacity {capacity}"
                )));
            }
            let page_size = class.size_bytes();
            let mut allocated = Vec::with_capacity(alloc_count);
            for _ in 0..alloc_count {
                let index = r.u32()?;
                let generation = r.u64()?;
                if index >= capacity {
                    return Err(PageError::Corrupt(format!(
                        "allocated page index {index} >= capacity {capacity}"
                    )));
                }
                let data = r.read_exact(page_size)?.to_vec();
                allocated.push((index, generation, data));
            }
            spaces.push(SnapshotSpace {
                name: space_name,
                class,
                capacity,
                generation_seqs,
                allocated,
            });
        }
        namespaces.push(SnapshotNamespace {
            name,
            generation,
            max_pages,
            max_bytes,
            meta,
            spaces,
        });
    }
    r.finish()?;
    Ok(Snapshot {
        last_lsn,
        namespaces,
    })
}
