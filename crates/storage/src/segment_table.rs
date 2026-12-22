//! Segment-format table operations (Phase 1 KV path).
//!
//! B+Tree index pages stay in the existing LCB-Tree (`Pager`). Ordinary
//! SegmentV2 leaf items store `key -> data_id (8B LE)`; VectorArena leaf items
//! store `key -> VectorRef (16B LE)`. Segment values are resolved through
//! `HandleTable` (`data_id -> RecordLoc`); VectorArena body IO is out of scope.

mod scan;
mod types;
mod vector_ref;
mod write;

#[cfg(test)]
mod tests;

pub use scan::{drop_segment_table_cleanup, purge_tombstones, seg_table_scan};
pub use types::{SegPutResult, SegmentBackend, SegmentError, VECTOR_REF_VALUE_LEN};
#[allow(unused_imports)]
pub(crate) use types::{encode_vector_ref, parse_vector_ref, payload_crc_required};
pub use vector_ref::{delete_vector_ref, lookup_vector_ref, put_vector_ref, scan_vector_refs};
#[allow(unused_imports)]
pub(crate) use vector_ref::{
    delete_vector_ref_raw, lookup_vector_ref_raw, put_vector_ref_raw, scan_vector_refs_mixed,
};
pub use write::{
    lookup_data_id, seg_table_delete, seg_table_delete_replay, seg_table_exists, seg_table_get,
    seg_table_put, seg_table_put_replay,
};
