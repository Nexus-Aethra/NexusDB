//! Single-layer vector table storage.
//!
//! Layout:
//! - `meta`: table schema, block catalog and tombstone blob codec
//! - `record`: packed vector record codec
//! - `extent_page`: contiguous extent header page codec
//! - `pages`: COW root/block metadata pages
//! - `table`: loaded table state machine
//! - `compaction`: incremental dead-block rewrite
//! - `snapshot`: immutable async-search snapshots

mod compaction;
mod error;
mod extent_page;
mod ivf;
mod load;
mod meta;
pub(crate) mod pages;
mod persist;
mod record;
mod snapshot;
mod table;

pub use compaction::VectorCompactionStats;
pub use error::VectorTableError;
pub use extent_page::{VECTOR_EXTENT_CAPACITY, validate_extent_bytes};
pub use ivf::{IvfListRange, IvfMeta, IvfState, IvfTrainSummary, train_ivf, write_ivf_extents};
pub use meta::{
    ExtentDescriptor, VectorIndexType, VectorTableMeta, decode_meta_blob, encode_meta_blob,
};
pub use pages::initial_vector_meta_page;
pub use record::VECTOR_RECORD_HEADER_LEN;
pub use snapshot::{
    VectorSnapshotEntry, VectorTableSnapshot, payload_from_active, payload_from_extent,
};
pub use table::{LiveRecord, VectorTable};
