//! Segment-format table operations (Phase 1 KV path).
//!
//! B+Tree index pages stay in the existing LCB-Tree (`Pager`). Ordinary
//! SegmentV2 leaf items store `key -> data_id (8B LE)`; VectorArena leaf items
//! store `key -> VectorRef (16B LE)`. Segment values are resolved through
//! `HandleTable` (`data_id -> RecordLoc`); VectorArena body IO is out of scope.

use std::io;
use std::ops::ControlFlow;
use std::path::Path;

use page::Vpid;
use page::{ItemKind, PAGE_HEADER_SIZE, decode_item, page_free_off};

use crate::btree::{
    btree_collect_leaves, btree_delete, btree_insert, btree_insert_replay, btree_lookup,
    btree_scan, btree_scan_from, btree_update,
};
use crate::handle_table::{HANDLE_ALIVE, HANDLE_TOMBSTONE, HandleTable};
use crate::pager::Pager;
use crate::segment_store::{
    GcStats, REC_KIND_EXTENT_MANIFEST, REC_KIND_TOMBSTONE, REC_KIND_VALUE, RecordLoc, SegmentStore,
};
use crate::table_directory::TableFormat;
use crate::vector::VectorRef;

#[derive(Debug, thiserror::Error)]
pub enum SegmentError {
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("btree error: {0}")]
    BTree(#[from] crate::btree::BTreeError),
    #[error("vector value requires GETVEC")]
    VectorValueRequiresGetVec,
    #[error("corrupt segment table data: {0}")]
    Corrupt(String),
    #[error("table format {actual:?} does not support vector refs")]
    UnsupportedTableFormat { actual: TableFormat },
}

impl From<SegmentError> for crate::registry::RegistryError {
    fn from(e: SegmentError) -> Self {
        match e {
            SegmentError::Io(io) => crate::registry::RegistryError::Io(io),
            other => crate::registry::RegistryError::TableOp(other.to_string()),
        }
    }
}

/// vector value 需要 payload CRC，防止 f32/metadata 比特翻转后静默改变检索结果.
pub(crate) fn payload_crc_required(value: &[u8]) -> bool {
    value.first() == Some(&crate::types::KV_TAG_VEC)
}

pub struct SegmentBackend {
    pub handles: HandleTable,
    pub segments: SegmentStore,
}

impl SegmentBackend {
    pub fn open(dir: &Path) -> io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let handles = HandleTable::open(&dir.join("handles"))?;
        let segments = SegmentStore::open(&dir.join("segments"))?;
        Ok(Self { handles, segments })
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.segments.sync()?;
        self.handles.sync()?;
        Ok(())
    }

    pub fn gc(&mut self) -> io::Result<GcStats> {
        self.segments.gc(&mut self.handles)
    }

    pub fn next_seq(&self) -> u64 {
        self.handles.next_seq()
    }
}

pub struct SegPutResult {
    pub new_root: Option<Vpid>,
    pub existed: bool,
    pub data_id: u64,
    pub seq: u64,
}

fn parse_data_id(v: &[u8]) -> Result<u64, SegmentError> {
    if v.len() == VECTOR_REF_VALUE_LEN {
        return Err(SegmentError::VectorValueRequiresGetVec);
    }
    if v.len() != 8 {
        return Err(SegmentError::Corrupt(format!(
            "index value should be 8B data_id, got {}",
            v.len()
        )));
    }
    Ok(u64::from_le_bytes(v.try_into().unwrap()))
}

/// Fixed B+Tree leaf value width for a VectorArena table.
pub const VECTOR_REF_VALUE_LEN: usize = 16;

pub(crate) fn parse_vector_ref(value: &[u8]) -> Result<VectorRef, SegmentError> {
    if value.len() != VECTOR_REF_VALUE_LEN {
        return Err(SegmentError::Corrupt(format!(
            "index value should be 16B VectorRef, got {}",
            value.len()
        )));
    }
    Ok(VectorRef {
        vector_id: u64::from_le_bytes(value[0..8].try_into().unwrap()),
        generation: u64::from_le_bytes(value[8..16].try_into().unwrap()),
    })
}

pub(crate) fn encode_vector_ref(vector_ref: VectorRef) -> [u8; VECTOR_REF_VALUE_LEN] {
    let mut value = [0u8; VECTOR_REF_VALUE_LEN];
    value[0..8].copy_from_slice(&vector_ref.vector_id.to_le_bytes());
    value[8..16].copy_from_slice(&vector_ref.generation.to_le_bytes());
    value
}

fn require_vector_arena(format: TableFormat) -> Result<(), SegmentError> {
    if matches!(format, TableFormat::Vector { .. }) {
        Ok(())
    } else {
        Err(SegmentError::UnsupportedTableFormat { actual: format })
    }
}

/// Look up a 16B VectorRef in a VectorArena table.
pub async fn lookup_vector_ref(
    pager: &mut Pager,
    root: Vpid,
    format: TableFormat,
    key: &[u8],
) -> Result<Option<VectorRef>, SegmentError> {
    require_vector_arena(format)?;
    lookup_vector_ref_raw(pager, root, key).await
}

pub(crate) async fn lookup_vector_ref_raw(
    pager: &mut Pager,
    root: Vpid,
    key: &[u8],
) -> Result<Option<VectorRef>, SegmentError> {
    match btree_lookup(pager, root, key).await? {
        Some(value) => Ok(Some(parse_vector_ref(&value)?)),
        None => Ok(None),
    }
}

/// Insert or replace a key's 16B VectorRef in a VectorArena table.
///
/// Returns the new root when the insertion splits the root page. No arena IO is
/// performed; the caller owns persistence of the referenced vector body.
pub async fn put_vector_ref(
    pager: &mut Pager,
    root: Vpid,
    format: TableFormat,
    key: &[u8],
    vector_ref: VectorRef,
) -> Result<Option<Vpid>, SegmentError> {
    require_vector_arena(format)?;
    put_vector_ref_raw(pager, root, key, vector_ref).await
}

pub(crate) async fn put_vector_ref_raw(
    pager: &mut Pager,
    root: Vpid,
    key: &[u8],
    vector_ref: VectorRef,
) -> Result<Option<Vpid>, SegmentError> {
    let value = encode_vector_ref(vector_ref);
    if btree_update(pager, root, key, &value).await? {
        Ok(None)
    } else {
        Ok(btree_insert(pager, root, key, &value).await?)
    }
}

/// Delete a key's VectorRef from a VectorArena table.
///
/// Returns true when an index entry was removed. Arena reclamation is left to
/// the arena layer.
pub async fn delete_vector_ref(
    pager: &mut Pager,
    root: Vpid,
    format: TableFormat,
    key: &[u8],
) -> Result<bool, SegmentError> {
    require_vector_arena(format)?;
    delete_vector_ref_raw(pager, root, key).await
}

pub(crate) async fn delete_vector_ref_raw(
    pager: &mut Pager,
    root: Vpid,
    key: &[u8],
) -> Result<bool, SegmentError> {
    Ok(btree_delete(pager, root, key).await?)
}

/// Scan a VectorArena table by key prefix in B+Tree key order.
///
/// The callback receives each matching key and its decoded 16B VectorRef.
/// Returning `ControlFlow::Break` stops the scan early.
pub async fn scan_vector_refs<F>(
    pager: &mut Pager,
    root: Vpid,
    format: TableFormat,
    prefix: &[u8],
    f: &mut F,
) -> Result<(), SegmentError>
where
    F: FnMut(&[u8], VectorRef) -> ControlFlow<()>,
{
    require_vector_arena(format)?;
    scan_vector_refs_impl(pager, root, prefix, f, false).await
}

/// Mixed SegmentV2 tables may also contain canonical vector refs under the
/// reserved `vec:` namespace. Non-16B values belong to ordinary KV and are
/// skipped by this variant.
pub(crate) async fn scan_vector_refs_mixed<F>(
    pager: &mut Pager,
    root: Vpid,
    prefix: &[u8],
    f: &mut F,
) -> Result<(), SegmentError>
where
    F: FnMut(&[u8], VectorRef) -> ControlFlow<()>,
{
    scan_vector_refs_impl(pager, root, prefix, f, true).await
}

async fn scan_vector_refs_impl<F>(
    pager: &mut Pager,
    root: Vpid,
    prefix: &[u8],
    f: &mut F,
    skip_non_vector: bool,
) -> Result<(), SegmentError>
where
    F: FnMut(&[u8], VectorRef) -> ControlFlow<()>,
{
    let mut parse_error = None;
    btree_scan(
        pager,
        root,
        prefix,
        &mut |key, value| match parse_vector_ref(value) {
            Ok(vector_ref) => f(key, vector_ref),
            Err(_error) if skip_non_vector && value.len() != VECTOR_REF_VALUE_LEN => {
                ControlFlow::Continue(())
            }
            Err(error) => {
                parse_error = Some(error);
                ControlFlow::Break(())
            }
        },
    )
    .await?;
    match parse_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

pub async fn lookup_data_id(
    pager: &mut Pager,
    root: Vpid,
    key: &[u8],
) -> Result<Option<u64>, SegmentError> {
    match btree_lookup(pager, root, key).await? {
        Some(v) => Ok(Some(parse_data_id(&v)?)),
        None => Ok(None),
    }
}

/// Put `(key, value)` into a segment-format table.
///
/// Overwrite of an existing key appends a new segment record and updates the
/// handle mapping only — it does NOT rewrite the B+Tree leaf page.
pub async fn seg_table_put(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
    key: &[u8],
    value: &[u8],
    payload_crc: bool,
) -> Result<SegPutResult, SegmentError> {
    if let Some(data_id) = lookup_data_id(pager, root, key).await? {
        let existed = match backend.handles.lookup(data_id)? {
            Some(e) => e.flags() == HANDLE_ALIVE,
            None => false,
        };
        let seq = backend.next_seq();
        let loc = backend
            .segments
            .write_value(data_id, 0, seq, value, payload_crc)?;
        backend.handles.put(data_id, loc, seq)?;
        return Ok(SegPutResult {
            new_root: None,
            existed,
            data_id,
            seq,
        });
    }

    // New key: allocate data_id, append record, then insert index entry.
    let data_id = backend.handles.alloc()?;
    let seq = backend.next_seq();
    let loc = backend
        .segments
        .write_value(data_id, 0, seq, value, payload_crc)?;
    backend.handles.put(data_id, loc, seq)?;
    match btree_insert(pager, root, key, &data_id.to_le_bytes()).await {
        Ok(new_root) => Ok(SegPutResult {
            new_root,
            existed: false,
            data_id,
            seq,
        }),
        Err(e) => {
            // Best-effort rollback: key insert failed, release the handle.
            let _ = backend.handles.free(data_id);
            Err(e.into())
        }
    }
}

/// Replay helper for WAL v2: idempotently write a record with a specific
/// `(data_id, seq)` and ensure the index entry exists.
#[allow(clippy::too_many_arguments)]
pub async fn seg_table_put_replay(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
    key: &[u8],
    value: &[u8],
    data_id: u64,
    txn_id: u64,
    seq: u64,
    payload_crc: bool,
) -> Result<Option<Vpid>, SegmentError> {
    let existing = lookup_data_id(pager, root, key).await?;
    if let Some(id) = existing
        && id != data_id
    {
        // Stale WAL record for a previous incarnation of this key. The
        // current index entry owns a newer handle and must not be overwritten.
        return Ok(None);
    }
    let target_id = existing.unwrap_or(data_id);
    if let Some(e) = backend.handles.lookup(target_id)? {
        // Only skip when the mapped record is the expected committed value.
        // A handle can survive a crash while its segment record was not
        // committed and has since been overwritten by replay.
        let matching = backend
            .segments
            .read_record(e.loc())
            .map(|(hdr, _)| {
                hdr.data_id == target_id
                    && hdr.seq >= seq
                    && matches!(hdr.kind, REC_KIND_VALUE | REC_KIND_EXTENT_MANIFEST)
            })
            .unwrap_or(false);
        if e.seq >= seq && matching {
            if existing.is_none() {
                return Ok(btree_insert_replay(pager, root, key, &target_id.to_le_bytes()).await?);
            }
            return Ok(None);
        }
    }
    backend.handles.ensure_id(target_id);
    let loc = backend
        .segments
        .write_value(target_id, txn_id, seq, value, payload_crc)?;
    backend.handles.put(target_id, loc, seq)?;
    if existing.is_none() {
        Ok(btree_insert_replay(pager, root, key, &target_id.to_le_bytes()).await?)
    } else {
        Ok(None)
    }
}

pub async fn seg_table_get(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
    key: &[u8],
) -> Result<Option<Vec<u8>>, SegmentError> {
    let Some(data_id) = lookup_data_id(pager, root, key).await? else {
        return Ok(None);
    };
    let Some(entry) = backend.handles.lookup(data_id)? else {
        return Ok(None);
    };
    if entry.flags() != HANDLE_ALIVE {
        return Ok(None);
    }
    backend
        .segments
        .read_kind_value(entry.loc())
        .map_err(Into::into)
}

pub async fn seg_table_exists(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
    key: &[u8],
) -> Result<bool, SegmentError> {
    let Some(data_id) = lookup_data_id(pager, root, key).await? else {
        return Ok(false);
    };
    Ok(matches!(
        backend.handles.lookup(data_id)?,
        Some(e) if e.flags() == HANDLE_ALIVE
    ))
}

/// Logical delete: append a tombstone record and mark the handle tombstone.
/// Does not rewrite the B+Tree leaf page (lazy tombstone).
pub async fn seg_table_delete(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
    key: &[u8],
) -> Result<Option<(u64, u64)>, SegmentError> {
    let Some(data_id) = lookup_data_id(pager, root, key).await? else {
        return Ok(None);
    };
    let Some(entry) = backend.handles.lookup(data_id)? else {
        return Ok(None);
    };
    if entry.flags() != HANDLE_ALIVE {
        return Ok(None);
    }
    let seq = backend.next_seq();
    let loc = backend
        .segments
        .append_record(REC_KIND_TOMBSTONE, data_id, 0, seq, &[], false)?;
    backend.handles.tombstone(data_id, loc, seq)?;
    Ok(Some((data_id, seq)))
}

/// Replay helper for WAL v2 delete.
pub async fn seg_table_delete_replay(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
    key: &[u8],
    data_id: u64,
    txn_id: u64,
    seq: u64,
) -> Result<bool, SegmentError> {
    let Some(id) = lookup_data_id(pager, root, key).await? else {
        return Ok(false);
    };
    if id != data_id {
        // Stale delete for an older handle incarnation; do not delete the
        // current key that now owns a different data_id.
        return Ok(false);
    }
    if let Some(e) = backend.handles.lookup(id)? {
        let matching = backend
            .segments
            .read_record(e.loc())
            .map(|(hdr, _)| {
                hdr.data_id == id
                    && hdr.seq >= seq
                    && matches!(
                        hdr.kind,
                        REC_KIND_VALUE | REC_KIND_EXTENT_MANIFEST | REC_KIND_TOMBSTONE
                    )
            })
            .unwrap_or(false);
        if matching {
            return Ok(false);
        }
    }
    let loc = backend
        .segments
        .append_record(REC_KIND_TOMBSTONE, id, txn_id, seq, &[], false)?;
    backend.handles.tombstone(id, loc, seq)?;
    Ok(true)
}

/// Bounded two-phase prefix/range scan.
///
/// Stage 1 collects `(key, data_id)` in batches of `batch_size` from the
/// B+Tree; stage 2 resolves handles, reads values in physical
/// `(segment_id, offset)` order, then invokes the synchronous callback in
/// the original B+Tree order. Supports early `Break`.
#[allow(clippy::too_many_arguments)]
pub async fn seg_table_scan<F>(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
    start: &[u8],
    prefix: &[u8],
    include_values: bool,
    batch_size: usize,
    f: &mut F,
) -> Result<(), SegmentError>
where
    F: FnMut(&[u8], &[u8]) -> ControlFlow<()>,
{
    let batch_size = batch_size.max(1);
    let mut cur_start: Vec<u8> = start.to_vec();
    let mut skip_first = false;
    loop {
        let mut batch: Vec<(Vec<u8>, u64)> = Vec::new();
        let mut skipped = false;
        btree_scan_from(pager, root, &cur_start, prefix, &mut |k, v| {
            if skip_first && !skipped && k == cur_start.as_slice() {
                skipped = true;
                return ControlFlow::Continue(());
            }
            if v.len() == VECTOR_REF_VALUE_LEN {
                return ControlFlow::Continue(());
            }
            let id = match parse_data_id(v) {
                Ok(id) => id,
                Err(_) => return ControlFlow::Break(()),
            };
            batch.push((k.to_vec(), id));
            if batch.len() >= batch_size {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .await?;
        if batch.is_empty() {
            break;
        }
        // If btree_scan returned a full batch there may be more; we always
        // probe again from the last key (skipping it) unless the batch was
        // short (which means the scan naturally ended).
        let exhausted = batch.len() < batch_size;
        let last_key = batch.last().unwrap().0.clone();
        let mut resolved: Vec<(Vec<u8>, u64, RecordLoc)> = Vec::with_capacity(batch.len());
        for (key, data_id) in batch {
            let Some(entry) = backend.handles.lookup(data_id)? else {
                continue;
            };
            if entry.flags() != HANDLE_ALIVE {
                continue;
            }
            resolved.push((key, data_id, entry.loc()));
        }

        let mut values: Vec<std::result::Result<Option<Vec<u8>>, SegmentError>> = Vec::new();
        if include_values {
            values.resize_with(resolved.len(), || Ok(None));
            let mut physical_order: Vec<usize> = (0..resolved.len()).collect();
            physical_order.sort_unstable_by_key(|&index| {
                let loc = resolved[index].2;
                (loc.segment_id, loc.offset)
            });
            for index in physical_order {
                values[index] = backend
                    .segments
                    .read_kind_value(resolved[index].2)
                    .map_err(SegmentError::from);
            }
        }

        for (index, (key, _, _)) in resolved.iter().enumerate() {
            let value = if include_values {
                match std::mem::replace(&mut values[index], Ok(None)) {
                    Ok(Some(value)) => value,
                    Ok(None) => continue,
                    Err(err) => return Err(err),
                }
            } else {
                Vec::new()
            };
            if let ControlFlow::Break(()) = f(key, &value) {
                return Ok(());
            }
        }
        if exhausted {
            break;
        }
        cur_start = last_key;
        skip_first = true;
    }
    Ok(())
}

/// Purge tombstone keys: delete their B+Tree index entries and return
/// the handles that may be freed after the index deletion is durable.
pub async fn purge_tombstones(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
) -> Result<Vec<u64>, SegmentError> {
    let mut all: Vec<(Vec<u8>, u64)> = Vec::new();
    btree_scan_from(pager, root, b"", b"", &mut |k, v| {
        if let Ok(id) = parse_data_id(v) {
            all.push((k.to_vec(), id));
        }
        ControlFlow::Continue(())
    })
    .await?;
    let mut handles_to_free = Vec::new();
    for (key, data_id) in all {
        let is_tombstone = matches!(
            backend.handles.lookup(data_id)?,
            Some(e) if e.flags() == HANDLE_TOMBSTONE
        );
        if !is_tombstone {
            continue;
        }
        if btree_delete(pager, root, &key).await? {
            handles_to_free.push(data_id);
        }
    }
    Ok(handles_to_free)
}

/// Release all handles referenced by a table's index tree (used by drop_table).
pub async fn drop_segment_table_cleanup(
    pager: &mut Pager,
    root: Vpid,
    backend: &mut SegmentBackend,
) -> Result<usize, SegmentError> {
    let leaves = btree_collect_leaves(pager, root).await?;
    let mut freed = 0usize;
    for leaf_vpid in leaves {
        let page = pager.read(leaf_vpid).await?;
        let free_off = page_free_off(&page[..]) as usize;
        let mut off = PAGE_HEADER_SIZE;
        let mut prev_key: Vec<u8> = Vec::new();
        let mut i = 0;
        while off < free_off {
            let Ok((item, n)) = decode_item(&page[..], off, ItemKind::Leaf) else {
                break;
            };
            let Ok(full) = item.full_key(&prev_key) else {
                break;
            };
            if i > 0 && !full.is_empty() && item.value.len() == 8 {
                let id = u64::from_le_bytes(item.value.try_into().unwrap());
                if backend.handles.free(id)? {
                    freed += 1;
                }
            }
            prev_key = full;
            off += n;
            i += 1;
        }
    }
    Ok(freed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_backend_open_creates_dirs() {
        let tmp = tempfile::tempdir().unwrap();
        let mut b = SegmentBackend::open(&tmp.path().join("seg")).unwrap();
        let id = b.handles.alloc().unwrap();
        let loc = b.segments.write_value(id, 0, 1, b"v", false).unwrap();
        b.handles.put(id, loc, 1).unwrap();
        b.sync().unwrap();
        assert!(tmp.path().join("seg").join("handles").exists());
        assert!(tmp.path().join("seg").join("segments").exists());
    }
}
