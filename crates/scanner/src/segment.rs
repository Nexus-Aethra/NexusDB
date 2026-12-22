//! Offline reader/writer for the SegmentV2 data store (pure std + page crate).
//!
//! Mirrors the on-disk formats written by `crates/storage`:
//! - `segments/db_<hex>/segments/seg_XXXXXXXX.dat` (8 MiB append-only segments)
//! - `segments/db_<hex>/handles/handle.{base,log,meta}` (data_id -> RecordLoc)
//!
//! The scanner stays async/engine-free: everything here is synchronous byte IO.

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

mod codec;
mod handles;
mod io;
#[cfg(test)]
mod tests;
mod types;

#[allow(unused_imports)]
pub use codec::{build_record, decode_record, decode_segment_slot, encode_segment_slot};
#[allow(unused_imports)]
pub use handles::{
    load_handles, read_handle_value, write_handles, HandleSnapshot, SegmentStoreWriter,
};
#[allow(unused_imports)]
pub use io::{
    discover_stores, list_segment_ids, read_record_at, read_segment_header, scan_segment,
    segment_path,
};
#[allow(unused_imports)]
pub use types::{
    crc32, record_kind_name, HandleEntry, RecordHeader, RecordLoc, ScannedRecord, SegmentHeader,
    StoreDir,
};
