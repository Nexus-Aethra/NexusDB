use crate::segment_store::RecordLoc;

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

pub(super) const PAGE_MAGIC: [u8; 4] = *b"NXHT";
pub(super) const PAGE_VERSION: u32 = 1;
pub(super) const META_MAGIC: u32 = 0x4E58_484D; // "NXHM"
pub(super) const META_SIZE: usize = 16;

// Packed loc bit layout.
pub(super) const FLAGS_MASK: u64 = 0xF;
pub(super) const LEN_SHIFT: u32 = 4;
pub(super) const OFFSET_SHIFT: u32 = 20;
pub(super) const SEG_SHIFT: u32 = 44;
pub(super) const LEN_MASK: u64 = 0xFFFF;
pub(super) const OFFSET_MASK: u64 = 0xFF_FFFF; // 24 bits
pub(super) const SEG_MASK: u64 = 0xF_FFFF; // 20 bits

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct HandleEntry {
    /// Packed physical location + flags.
    pub(super) loc: u64,
    pub seq: u64,
}

impl HandleEntry {
    pub(super) fn pack(segment_id: u32, offset: u32, len: u16, flags: u16) -> u64 {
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
