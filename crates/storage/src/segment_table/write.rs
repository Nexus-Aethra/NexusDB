use page::Vpid;

use crate::btree::{btree_insert, btree_insert_replay, btree_lookup};
use crate::handle_table::HANDLE_ALIVE;
use crate::pager::Pager;
use crate::segment_store::{REC_KIND_EXTENT_MANIFEST, REC_KIND_TOMBSTONE, REC_KIND_VALUE};

use super::types::{SegPutResult, SegmentBackend, SegmentError, parse_data_id};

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
