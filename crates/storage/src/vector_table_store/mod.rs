//! StorageEngine single-layer vector table facade.
//!
//! Split by lifecycle: catalog creation/lazy load, point mutations, async
//! search snapshots, maintenance (flush/compaction) and WAL replay.

mod ivf;
mod lifecycle;
mod maintenance;
mod mutation;
mod recovery;

use crate::engine::StorageEngine;
use crate::registry::RegistryError;
use crate::vector_table::VectorTableError;

pub use maintenance::VectorCompactionSummary;

pub(super) fn map_table_op(error: VectorTableError) -> RegistryError {
    match error {
        VectorTableError::Io(io) => RegistryError::Io(io),
        other => RegistryError::TableOp(other.to_string()),
    }
}

impl StorageEngine {
    pub(super) fn vector_key(db: &str, table: &str) -> (String, String) {
        (db.to_string(), table.to_string())
    }
}
