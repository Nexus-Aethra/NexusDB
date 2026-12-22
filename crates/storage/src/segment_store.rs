//! Append-only segment store for immutable data records (Phase 1).
//!
//! Segment file layout:
//! - 0..4096      header slot A
//! - 4096..8192   header slot B
//! - 8192..       appended records (8-byte aligned)
//!
//! Header slots alternate by `header_sequence` parity. Data is fsynced before

mod cache;
mod codec;
mod gc;
mod helpers;
mod read;
mod store;
mod types;

#[cfg(test)]
mod tests;

pub use helpers::{header_summary, list_segment_ids};
pub use store::SegmentStore;
pub use types::{
    GcStats, MAX_INLINE_PAYLOAD, MAX_RECORD_TOTAL, REC_FLAG_PAYLOAD_CRC, REC_KIND_EXTENT_DATA,
    REC_KIND_EXTENT_MANIFEST, REC_KIND_TOMBSTONE, REC_KIND_TXN_COMMIT, REC_KIND_VALUE,
    RECORD_HEADER_SIZE, RecordHeader, RecordLoc, SEGMENT_DATA_START, SEGMENT_HEADER_SLOT,
    SEGMENT_SIZE, SegmentHeader,
};
