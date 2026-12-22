//! TableDirectory: 每 db 一棵 BTree (table_name → table_root_vpid).
//!
//! Table values are 16-byte descriptors: root vpid + format + page size.
//! Ordinary KV tables use `segment_v2`; vector tables store their fixed
//! `VectorIndexType` in the format marker and point at a `VectorMeta` root
//! page rather than a per-vector B+Tree.

mod directory;
mod types;

#[cfg(test)]
mod tests;

pub use directory::TableDirectory;
pub use types::*;
