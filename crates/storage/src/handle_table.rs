//! Handle table: `data_id -> RecordLoc` mapping for the segment data store.
//!
//! Layout (Phase 1):
//! - Base: sparse 4 KiB pages, 32 B page header + 254 × 16 B entries.
//! - Delta log: append-only 32 B records, last-write-wins replay.
//! - Meta: 16 B high-water (`next_id`) file written on merge.
//!
//! Entry (16 B):
//! - packed `loc` u64: `segment_id(20) | offset(24) | len(16) | flags(4)`
//! - `seq` u64 (monotonic logical sequence, also serves as generation)
//! - flags: 0 = free, 1 = alive, 2 = tombstone.

mod format;
mod ops;
mod store;

#[cfg(test)]
mod tests;

pub use format::*;
pub use store::HandleTable;
