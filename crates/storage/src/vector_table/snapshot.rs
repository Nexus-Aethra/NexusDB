//! Immutable search snapshots and payload extraction helpers.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use crate::vector::{VectorDtype, VectorMetric, VectorRef};

use super::error::VectorTableError;
use super::ivf::IvfState;
use super::meta::{ExtentDescriptor, VectorIndexType};
use super::record::parse_record;

/// Immutable search snapshot.  It owns only metadata/offsets and an Arc to the
/// active buffer, so the async search can run without borrowing the engine.
#[derive(Clone)]
pub struct VectorTableSnapshot {
    pub dim: u32,
    pub metric: Option<VectorMetric>,
    pub dtype: VectorDtype,
    pub index_type: VectorIndexType,
    pub epoch: u64,
    pub generation: u64,
    pub cache_namespace: u64,
    pub block_dir: PathBuf,
    pub extents: HashMap<u64, ExtentDescriptor>,
    pub entries: Vec<VectorSnapshotEntry>,
    pub active: Arc<Vec<u8>>,
    /// Optional static IVF sidecar shared with the search path.
    pub ivf: Option<Arc<IvfState>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorSnapshotEntry {
    pub key: Vec<u8>,
    pub vector_ref: VectorRef,
    pub extent_id: u64,
    pub record_offset: u32,
    pub payload_offset: u32,
    pub payload_len: u32,
}

/// Extract the payload of a snapshot entry from a full extent buffer.
pub fn payload_from_extent<'a>(
    extent_bytes: &'a [u8],
    entry: &VectorSnapshotEntry,
) -> Result<&'a [u8], VectorTableError> {
    let offset = entry.record_offset as usize;
    let parsed = parse_record(extent_bytes, offset)?;
    if parsed.vector_ref != entry.vector_ref || parsed.key != entry.key.as_slice() {
        return Err(VectorTableError::Corrupt(
            "snapshot entry does not match record".into(),
        ));
    }
    Ok(parsed.payload)
}

pub fn payload_from_active<'a>(
    active: &'a [u8],
    entry: &VectorSnapshotEntry,
) -> Result<&'a [u8], VectorTableError> {
    let start = entry.payload_offset as usize;
    let end = start
        .checked_add(entry.payload_len as usize)
        .ok_or_else(|| VectorTableError::Corrupt("active payload overflow".into()))?;
    if end > active.len() {
        return Err(VectorTableError::Corrupt(
            "active payload out of bounds".into(),
        ));
    }
    Ok(&active[start..end])
}
