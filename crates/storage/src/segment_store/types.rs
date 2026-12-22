pub const SEGMENT_SIZE: usize = 8 * 1024 * 1024;
pub const SEGMENT_HEADER_SLOT: usize = 4096;
pub const SEGMENT_DATA_START: u64 = 8192;
pub const RECORD_HEADER_SIZE: usize = 64;
pub const MAX_INLINE_PAYLOAD: usize = 60 * 1024;
pub const MAX_RECORD_TOTAL: usize = u16::MAX as usize;

pub(super) const SEG_MAGIC: [u8; 8] = *b"NXSEG001";
pub(super) const SEG_VERSION: u32 = 1;
pub(super) const REC_MAGIC: [u8; 4] = *b"NXR1";
pub(super) const REC_VERSION: u16 = 1;

pub const REC_KIND_VALUE: u16 = 1;
pub const REC_KIND_TOMBSTONE: u16 = 2;
pub const REC_KIND_EXTENT_MANIFEST: u16 = 3;
pub const REC_KIND_EXTENT_DATA: u16 = 4;
pub const REC_KIND_TXN_COMMIT: u16 = 5;
pub const REC_FLAG_PAYLOAD_CRC: u16 = 1;
pub(super) const MAX_CACHED_INACTIVE_SEGMENTS: usize = 64;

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
